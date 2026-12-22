# frozen_string_literal: true

require_relative "support/managed_queues_test_case"

class ManagedQueuesFifoTest < ManagedQueuesTestCase
  it "gives identical jobs on the default FIFO queue distinct deduplication keys" do
    configure(queue: "payments.fifo")
    @sqs.stub_responses(:send_message_batch, successful_batch)
    job = ReportJob.new(41)
    job.queue_name = :default
    job.enqueue
    ActiveJob.perform_all_later(ReportJob.new(41), ReportJob.new(41))

    assert_equal ["#{PREFIX}/payments-lab.fifo"] * 2, sends.pluck(:queue_url)
    entries = [sends.first, *sends.last.fetch(:entries)]
    assert_equal ["payments.fifo"] * 3, entries.pluck(:message_group_id)
    entries.each { |entry| refute entry.key?(:delay_seconds) }
    keys = entries.pluck(:message_deduplication_id)
    assert keys.all?(&:present?)
    assert_equal 3, keys.uniq.size
  end

  class TenantJob < ActiveJob::Base
    fair_group { "tenant-#{arguments.fetch(0)}" }
  end

  class OrderJob < TenantJob
    fifo_settings queue: :orders,
                  group: -> { "account-#{arguments.fetch(0)}" },
                  dedup_by: -> { "order-#{arguments.fetch(1)}" }
  end

  class FairOrderJob < OrderJob
    queue_as :reports
    fair_group :tenant
  end

  it "rejects a fair_group declaration without a value or block" do
    assert_raises(ArgumentError) { Class.new(FairOrderJob).fair_group }
  end

  it "uses an explicit fair group on Standard and keeps inherited keys on FIFO" do
    FairOrderJob.perform_later
    FairOrderJob.set(queue: "orders.fifo").perform_later(8, 90)

    standard, fifo = sends
    assert_equal ["#{PREFIX}/reports-lab", "#{PREFIX}/orders-lab.fifo"], sends.pluck(:queue_url)
    assert_equal "tenant", standard.fetch(:message_group_id)
    refute standard.key?(:message_deduplication_id)
    assert_equal "tenant", payload.fetch("fair_group_id")
    assert_equal ["account-8", "order-90"], fifo.values_at(:message_group_id, :message_deduplication_id)
    refute payload(1).key?("fair_group_id")
  end

  it "rejects a delayed FIFO message or a Standard deduplication key" do
    assert_raises(Queues::InvalidDispatch) { OrderJob.set(wait: 1).perform_later(7, 42) }
    assert_raises(Queues::InvalidDispatch) { OrderJob.set(queue: :orders).perform_later(7, 42) }
    assert_raises(Queues::InvalidDispatch) do
      ActiveJob.perform_all_later(TenantJob.new(8), OrderJob.new(7, 42).set(queue: :orders))
    end
    assert_empty sends
  end

  it "uses the queue name when routing a fair job to FIFO" do
    TenantJob.set(queue: "orders.fifo").perform_later

    assert_equal ["#{PREFIX}/orders-lab.fifo", "orders.fifo"], sends.sole.values_at(:queue_url, :message_group_id)
    refute payload.key?("fair_group_id")
  end

  class GroupedOrderJob < OrderJob
    fifo_settings queue: "orders.fifo", group: "team"
  end

  it "uses FIFO settings for individual and batched jobs when both queue types exist" do
    OrderJob.perform_later(7, 89)
    @sqs.stub_responses(:send_message_batch, successful_batch)
    ActiveJob.perform_all_later(
      OrderJob.new(8, 90).set(queue: "priority.fifo"),
      GroupedOrderJob.new(7, 9), GroupedOrderJob.new(7, 10).set(queue: :orders)
    )

    single, priority, grouped, standard = sends
    queues = %w[orders-lab.fifo priority-lab.fifo orders-lab.fifo orders-lab].map { |name| "#{PREFIX}/#{name}" }
    assert_equal queues, sends.pluck(:queue_url)
    assert_equal ["account-7", "order-89"], single.values_at(:message_group_id, :message_deduplication_id)
    assert_equal ["account-8", "order-90"],
                 priority.fetch(:entries).sole.values_at(:message_group_id, :message_deduplication_id)
    entry = grouped.fetch(:entries).sole
    assert_equal "team", entry.fetch(:message_group_id)
    refute_equal "order-9", entry.fetch(:message_deduplication_id)
    standard_entry = standard.fetch(:entries).sole
    assert_empty standard_entry.slice(:message_group_id, :message_deduplication_id)
    refute JSON.parse(standard_entry.fetch(:message_body)).key?("fair_group_id")
  end

  it "runs a FIFO job on its second delivery with one try" do
    ReportJob.set(queue: "orders.fifo").perform_later(42)

    assert_equal [CLOSED], deliver(delivery(count: 2), tries: 1)
    assert_equal [42], @runs.map(&:report_id)
  end

  class FailingReportJob < ReportJob
    queue_as "orders.fifo"

    def perform(id)
      super
      raise "unavailable"
    end
  end

  class RetryJob < FailingReportJob
    retry_on RuntimeError, wait: 7, attempts: 3, jitter: 0 do
      # Handled exhaustion closes the final delivery.
    end
  end

  class InheritedJob < RetryJob; end

  it "closes deliveries past the inherited FIFO retry limit" do
    InheritedJob.perform_later(42)
    results = deliver(*(1..4).map { |count| delivery(count: count) })

    assert_equal [1, 2, 3], @runs.map(&:executions)
    assert_equal [["released", 7], ["released", 7], CLOSED, CLOSED], results
    assert_equal 1, sends.size
  end

  class UnlimitedJob < FailingReportJob
    retry_on RuntimeError, wait: 5, attempts: :unlimited, jitter: 0
  end

  it "allows unlimited retries beyond the usual cap" do
    UnlimitedJob.perform_later(42)
    assert_equal [["released", 5]], deliver(delivery(count: 99))
    assert_equal 1, sends.size
  end

  class MoveJob < OrderJob
    def perform(_account_id, _order_id, destination)
      raise "destination failed" if queue_name == destination

      retry_job(wait: 3)
      arguments[0] = 99
      retry_job(queue: destination, wait: 0)
    end
  end

  it "replaces a pending FIFO return with a move to FIFO or Standard" do
    start_log
    MoveJob.perform_later(7, 42, "moved.fifo")
    MoveJob.perform_later(8, 43, "reports")
    agent_results do
      assert_equal [CLOSED, CLOSED], deliver(delivery(0, retries: 2), delivery(1, retries: 2))
    end

    original_key = sends.first.fetch(:message_deduplication_id)
    fifo_move, standard_move = sends.drop(2)
    assert_equal "order-42", original_key
    assert_equal ["#{PREFIX}/moved-lab.fifo", "account-99"], fifo_move.values_at(:queue_url, :message_group_id)
    refute_equal original_key, fifo_move.fetch(:message_deduplication_id)
    assert_equal "#{PREFIX}/reports-lab", standard_move.fetch(:queue_url)
    assert_empty standard_move.slice(:message_group_id, :message_deduplication_id)
    [payload(2), payload(3)].each do |body|
      assert_equal 2, body.fetch("worker_retries")
      assert_equal [1, nil], body.fetch("data").values_at("executions", "exception_executions")
    end
    assert_equal [%w[queued reports], ["ack", nil], %w[released orders.fifo]], events.last(3).pluck("type", "queue")

    assert_equal [CLOSED], deliver(delivery(3), tries: 3)
    assert_equal 4, sends.size
    assert_equal 2, failure.fetch("attempts")
  end

  class FifoJob < ActiveJob::Base
    queue_as "orders.fifo"
  end

  class MoveThenReleaseJob < FifoJob
    retry_on StandardError, attempts: 3, queue: "reports", wait: 0
    RESULTS = []

    def perform
      return if queue_name == "reports"

      retry_job(queue: "reports", wait: 0)
      RESULTS << retry_job(queue: "orders.fifo", wait: 10)
    end
  end

  it "rejects a return after a move without triggering retry_on" do
    MoveThenReleaseJob::RESULTS.clear
    MoveThenReleaseJob.perform_later
    assert_equal [CLOSED, CLOSED], run_jobs(2, tries: 3)
    assert_equal [false], MoveThenReleaseJob::RESULTS
    assert_equal 2, sends.size
  end

  class PendingJob < FifoJob
    def perform(*)
      retry_job(wait: 3)
      raise "failed"
    end
  end

  class DiscardJob < PendingJob
    discard_on RuntimeError
    after_discard { |job| job.retry_job(wait: job.arguments.first) if job.arguments.first }
  end

  class ExhaustedJob < PendingJob
    retry_on(RuntimeError, attempts: 1) { |job| job.retry_job(wait: job.arguments.first) if job.arguments.first }
  end

  {DiscardJob => "after_discard", ExhaustedJob => "retry_on"}.each do |job, handler|
    it "clears the pending release before #{handler} can request another" do
      start_log
      job.perform_later
      job.perform_later(7)

      assert_equal [CLOSED, ["released", 7]], run_jobs(2, tries: 3)
      assert_equal %w[processed released], event_types - %w[queued started]
      assert_equal 2, sends.size
    end
  end

  it "fails instead of releasing when the error escapes" do
    start_log
    PendingJob.perform_later
    assert_equal [CLOSED], run_jobs(tries: 3)
    assert_equal %w[queued started failed_job failed], event_types
    assert_equal 1, sends.size
  end

  class ReleaseJob < FifoJob
    def perform(delay)
      retry_job(wait: delay)
      retry_job(wait: 7)
    rescue ManagedQueues::InvalidDispatch
      retry_job(wait: 43_200)
    end
  end

  it "reports the last valid retry delay to the Agent" do
    ReleaseJob.perform_later(3)
    ReleaseJob.perform_later(43_201)
    assert_equal [["released", 7], ["released", 43_200]], run_jobs(2)
    assert_equal 2, sends.size
  end

  class FallbackJob < FifoJob
    discard_on(RuntimeError) { |job| job.retry_job(queue: "orders.fifo", wait: 9) }

    def perform
      return if retry_job(queue: "reports", wait: 0)
      return if retry_job(queue: "orders.fifo", wait: 7)
      return if retry_job(queue: "later", wait: 0)

      raise "no fallback"
    end
  end

  it "blocks both fallbacks and discard_on after a lost response" do
    start_log
    FallbackJob.perform_later
    original = delivery
    @sqs.stub_responses(:send_message, Seahorse::Client::NetworkingError.new(EOFError.new))

    assert_equal [CLOSED], deliver(original, tries: 3)
    assert_equal 2, sends.size
    assert_includes failure.fetch("exception_preview"), "SQS may have accepted"
  end

  it "allows fallback only on a definite first-attempt rejection" do
    originals = Array.new(3) do |index|
      FallbackJob.perform_later
      delivery(index)
    end
    retried = lambda do |request|
      request.retries = 1
      "AccessDenied"
    end
    @sqs.stub_responses(:send_message, "AccessDenied", "RequestTimeout", retried)

    assert_equal [["released", 7], CLOSED, CLOSED], deliver(*originals, tries: 3)
    assert_equal 6, sends.size
  end

  it "runs jobs without a receive count but disables releases" do
    ReportJob.set(queue: "orders.fifo").perform_later(42)
    ReleaseJob.perform_later(1)
    FailingReportJob.perform_later(43)
    items = Array.new(3) { |i| delivery(i).except("attributes") }

    assert_equal [CLOSED] * 3, deliver(*items, tries: 3)
    assert_equal [42, 43], @runs.map(&:report_id)
    assert_equal 3, sends.size
  end

  it "adds FIFO receives to the worker retries already spent" do
    FailingReportJob.perform_later(42)
    first = delivery(retries: 1, count: 2)
    last = delivery(retries: 1, count: 3)
    assert_equal [["released", 6], CLOSED], deliver(first, last, tries: 4, backoff: 6)
    assert_equal [2, 3], @runs.map(&:executions)
    receipts = @agent.requests.filter_map { |_, _, body| body&.values_at("messageId", "receiptHandle") }
    assert_equal [first, last].pluck("messageId", "receiptHandle"), receipts
    assert_equal 1, sends.size
  end
end
