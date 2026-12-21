# frozen_string_literal: true

require_relative "support/managed_queues_test_case"

class ManagedQueuesFifoTest < ManagedQueuesTestCase
  class OrderedJob < ReportJob
    queue_as "orders.fifo"

    def perform(id)
      super
      raise "unavailable"
    end
  end

  class RetryJob < OrderedJob
    retry_on RuntimeError, wait: 7, attempts: 3, jitter: 0 do
      # Handled exhaustion closes the final delivery.
    end
  end

  class InheritedJob < RetryJob; end

  class UnlimitedJob < OrderedJob
    retry_on RuntimeError, wait: 5, attempts: :unlimited, jitter: 0
  end

  class FifoJob < ActiveJob::Base
    queue_as "orders.fifo"
  end

  class MoveJob < FifoJob
    include LaravelCloud::ManagedQueues::MessageAttributes

    message_group_id { "tenant-#{arguments.first}" }
    message_deduplication_id { "order-#{arguments.first}" }

    def perform(_id, destination)
      raise "destination failed" if queue_name == destination

      retry_job(wait: 3)
      retry_job(queue: destination, wait: 0)
    end
  end

  class PendingJob < FifoJob
    def perform(*)
      retry_job(wait: 3)
      raise "failed"
    end
  end

  class DiscardJob < PendingJob
    discard_on(RuntimeError) { |job| job.retry_job(wait: 9) if job.arguments.first }
  end

  class ExhaustedJob < PendingJob
    retry_on(RuntimeError, attempts: 1) { |job| job.retry_job(wait: 7) if job.arguments.first == "retry" }
    after_discard { |job| job.retry_job(wait: 8) if job.arguments.first == "after" }
  end

  class ReleaseJob < FifoJob
    def perform(delay)
      retry_job(wait: delay)
      retry_job(wait: 7)
    rescue LaravelCloud::ManagedQueues::InvalidDispatch
      retry_job(wait: 43_200)
    end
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

  class MoveThenReleaseJob < FifoJob
    retry_on StandardError, attempts: 3, queue: "reports", wait: 0
    RESULTS = []

    def perform
      return if queue_name == "reports"

      retry_job(queue: "reports", wait: 0)
      RESULTS << retry_job(queue: "orders.fifo", wait: 10)
    end
  end

  it "groups new jobs by the default FIFO queue with distinct keys" do
    configure(queue: "orders.fifo")
    @sqs.stub_responses(:send_message_batch, successful_batch)
    ActiveJob.perform_all_later([ReportJob.new(42), ReportJob.new(43)])

    request = sends.sole
    assert_equal "#{PREFIX}/orders-lab.fifo", request.fetch(:queue_url)
    entries = request.fetch(:entries)
    assert_equal ["orders.fifo"] * 2, entries.pluck(:message_group_id)
    entries.each { |entry| refute entry.key?(:delay_seconds) }
    assert_equal 2, entries.pluck(:message_deduplication_id).compact.uniq.size
  end

  it "rejects a delayed FIFO message or a Standard deduplication key" do
    assert_raises(Queues::InvalidDispatch) { OrderedJob.set(wait: 1).perform_later(42) }
    assert_raises(Queues::InvalidDispatch) { MoveJob.set(queue: "reports").perform_later(42, "slow") }
    assert_empty sends
  end

  it "closes deliveries past the inherited FIFO retry limit" do
    InheritedJob.perform_later(42)
    results = deliver(*(1..4).map { |count| delivery(count: count) })

    assert_equal [1, 2, 3], @runs.map(&:executions)
    assert_equal [["released", 7], ["released", 7], CLOSED, CLOSED], results
    assert_equal 1, sends.size
  end

  it "allows unlimited retries beyond the usual cap" do
    UnlimitedJob.perform_later(42)
    assert_equal [["released", 5]], deliver(delivery(count: 99))
    assert_equal 1, sends.size
  end

  it "replaces a pending FIFO return with a move to FIFO or Standard" do
    start_log
    MoveJob.perform_later(42, "moved.fifo")
    MoveJob.perform_later(43, "reports")
    agent_results do
      assert_equal [CLOSED, CLOSED], deliver(delivery(0, retries: 2), delivery(1, retries: 2))
    end

    original_key = sends.first.fetch(:message_deduplication_id)
    fifo_move, standard_move = sends.drop(2)
    assert_equal "order-42", original_key
    assert_equal ["#{PREFIX}/moved-lab.fifo", "tenant-42"], fifo_move.values_at(:queue_url, :message_group_id)
    refute_equal original_key, fifo_move.fetch(:message_deduplication_id)
    assert_equal "#{PREFIX}/reports-lab", standard_move.fetch(:queue_url)
    assert_empty standard_move.slice(:message_group_id, :message_deduplication_id)
    assert_equal [2, 2], [payload(2), payload(3)].pluck("worker_retries")
    assert_equal 1, payload(2).dig("data", "executions")
    assert_equal [%w[queued reports], ["ack", nil], %w[released orders.fifo]], events.last(3).pluck("type", "queue")

    assert_equal [CLOSED], deliver(delivery(3), tries: 3)
    assert_equal 4, sends.size
    assert_equal 2, failure.fetch("attempts")
  end

  it "rejects a return after a move without triggering retry_on" do
    MoveThenReleaseJob::RESULTS.clear
    MoveThenReleaseJob.perform_later
    assert_equal [CLOSED, CLOSED], run_jobs(2, tries: 3)
    assert_equal [false], MoveThenReleaseJob::RESULTS
    assert_equal 2, sends.size
  end

  it "clears a pending release before discard can request another" do
    start_log
    DiscardJob.perform_later
    DiscardJob.perform_later(true)

    assert_equal [CLOSED, ["released", 9]], run_jobs(2, tries: 3)
    assert_equal 2, sends.size
    assert_equal %w[processed released], event_types - %w[queued started]
  end

  it "clears a pending release before retry exhaustion and after_discard" do
    start_log
    ExhaustedJob.perform_later
    ExhaustedJob.perform_later("retry")
    ExhaustedJob.perform_later("after")

    assert_equal [CLOSED, ["released", 7], ["released", 8]], run_jobs(3, tries: 3)
    assert_equal 3, sends.size
    assert_equal %w[processed released released], event_types - %w[queued started]
  end

  it "fails instead of releasing when the error escapes" do
    start_log
    PendingJob.perform_later
    assert_equal [CLOSED], run_jobs(tries: 3)
    assert_equal %w[queued started failed_job failed], event_types
    assert_equal 1, sends.size
  end

  it "uses the last delay and accepts a correction to twelve hours" do
    ReleaseJob.perform_later(3)
    ReleaseJob.perform_later(43_201)
    assert_equal [["released", 7], ["released", 43_200]], run_jobs(2)
    assert_equal 2, sends.size
  end

  it "blocks both fallbacks and discard_on after a lost response" do
    start_log
    FallbackJob.perform_later
    @sqs.stub_responses(:send_message, Seahorse::Client::NetworkingError.new(EOFError.new), { message_id: "duplicate" })

    assert_equal [CLOSED], run_jobs(tries: 3)
    assert_equal 2, sends.size
    assert_includes failure.fetch("exception_preview"), "SQS may have accepted"
  end

  it "allows FIFO fallback when client setup fails before SendMessage" do
    FallbackJob.perform_later
    configure(sqs: nil)
    unavailable = ->(**) { raise ArgumentError, "client configuration" }

    Aws::SQS::Client.stub(:new, unavailable) do
      assert_equal [["released", 7]], run_jobs(tries: 3)
    end
  end

  it "allows fallback only on a definite first-attempt rejection" do
    3.times { FallbackJob.perform_later }
    retried = lambda do |request|
      request.retries = 1
      "AccessDenied"
    end
    @sqs.stub_responses(:send_message, "AccessDenied", "RequestTimeout", retried)

    results = run_jobs(3, tries: 3)
    assert_equal ["released", 7], results.first
    assert_equal [CLOSED, CLOSED], results.drop(1)
    assert_equal 6, sends.size
  end

  it "runs jobs without a receive count but disables releases" do
    ReportJob.set(queue: "orders.fifo").perform_later(42)
    ReleaseJob.perform_later(1)
    OrderedJob.perform_later(43)
    items = Array.new(3) { |i| delivery(i).except("attributes") }

    assert_equal [CLOSED] * 3, deliver(*items, tries: 3)
    assert_equal [42, 43], @runs.map(&:report_id)
    assert_equal 3, sends.size
  end

  it "adds FIFO receives to the worker retries already spent" do
    OrderedJob.perform_later(42)
    first = delivery(retries: 1)
    last = delivery(retries: 1, count: 2)
    deliver(first, last, tries: 3, backoff: 6)

    released = first.slice("messageId", "receiptHandle").merge("status" => "released", "delay" => 6)
    processed = last.slice("messageId", "receiptHandle").merge("status" => "processed")
    posts = @agent.requests.select { |method, _path, _body| method == "POST" }
    assert_equal [["POST", "/result", released], ["POST", "/result", processed]], posts
    assert_equal 1, sends.size
  end
end
