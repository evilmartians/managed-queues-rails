# frozen_string_literal: true

require_relative "support/managed_queues_test_case"

class ManagedQueuesJobRetriesTest < ManagedQueuesTestCase
  RETRY_TIME = Time.utc(2026, 1, 1)

  class MixedRetryJob < ReportJob
    fair_group { arguments.first }
    retry_on ArgumentError, wait: 11, jitter: 0, attempts: 2, queue: "slow"

    def perform(tenant)
      super
      tenant << "-#{executions}"
      raise ArgumentError if executions.even?

      raise "worker retry"
    end

    def serialize
      super.merge("app_attempt" => executions)
    end
  end

  class RetryTwiceJob < ActiveJob::Base
    def perform
      retry_job(queue: "slow", wait: 3)
      retry_job(queue: "later", wait: 4)
    end
  end

  class CallbackJob < RetryTwiceJob
    after_perform { raise "private data" }
  end

  OldJob = CallbackJob

  class DiscardAfterRetryJob < ActiveJob::Base
    discard_on(RuntimeError) { |job| job.retry_job(wait: 9) }

    def perform
      retry_job(wait: 3)
      raise "late failure"
    end
  end

  class ParentJob < ActiveJob::Base
    def perform(child = false)
      return if child

      report = ManagedQueuesTestCase::ReportJob.new(42)
      report.job_id = job_id
      self.class.perform_later(true)
      report.dup.enqueue
      ActiveJob.perform_all_later(self.class.new(true), report)
    end
  end

  class MixedBatchJob < ActiveJob::Base
    def perform
      unserializable = ManagedQueuesTestCase::ReportJob.new(Object.new)
      ActiveJob.perform_all_later(unserializable, dup)
    end
  end

  class ParentWithInvalidChildJob < ActiveJob::Base
    INVALID_ARGUMENT = "private child value\xff"

    def perform
      ManagedQueuesTestCase::ReportJob.perform_later(INVALID_ARGUMENT)
    end
  end

  class NestedRetryJob < ActiveJob::Base
    def perform
      retry_job(queue: "orders.fifo", wait: 0)
    end

    def serialize
      retry_job(queue: "reports", wait: 0) if queue_name == "orders.fifo"
      super
    end
  end

  class FiberJob < FailingJob
    retry_on RuntimeError, wait: 0, attempts: 3
    around_enqueue { |_, enqueue| Fiber.new { enqueue.call }.resume }
  end

  before { start_log }

  it "keeps the Rails retry state when worker retries surround a queue move" do
    job = Time.stub(:now, RETRY_TIME - 30) { MixedRetryJob.perform_later("original") }
    Time.stub(:now, RETRY_TIME) { assert_equal [CLOSED] * 4, run_jobs(4, tries: 4, backoff: 7) }

    assert_equal [1, 2, 3, 4], @runs.map(&:executions)
    assert_equal [job.job_id], @runs.map(&:job_id).uniq
    assert_equal %w[m0 m1 m2 m3], @runs.map(&:provider_job_id)
    assert_equal ["original"] * 4, sends.pluck(:message_group_id)

    assert_retry 1, queue: "reports", delay: 7, worker_retries: 1, argument: "original", rails_retries: 0
    assert_retry 2, queue: "slow", delay: 11, worker_retries: 1, argument: "original-2", rails_retries: 1
    assert_retry 3, queue: "slow", delay: 7, worker_retries: 2, argument: "original-2", rails_retries: 1

    failed = failure
    assert_includes failed.fetch("exception_preview"), "ArgumentError"
    replay = JSON.parse(failed.fetch("payload")).fetch("data")
    assert_equal [["original-2"], 2], replay.values_at("arguments", "app_attempt")
  end

  it "allows a corrected destination after a confirmed rejection" do
    rejections = [
      "InvalidMessageContents",
      sqs_rejection("AWS.SimpleQueueService.NonExistentQueue", "com.amazonaws.sqs#QueueDoesNotExist"),
      sqs_rejection("InvalidParameterValue")
    ]
    accepted = {message_id: "accepted"}
    rejections.each do |rejection|
      @sqs.stub_responses(:send_message, accepted, rejection, accepted)
      original = sends.size
      RetryTwiceJob.perform_later
      assert_equal [CLOSED], deliver(delivery(original), tries: 3)
      assert_equal ["#{PREFIX}/slow-lab", "#{PREFIX}/later-lab"], sends.drop(original + 1).pluck(:queue_url)
    end
    refute_includes event_types, "failed_job"
    refute_includes @diagnostics.string, "replacement was accepted"
  end

  it "keeps the first replacement despite a class alias and a callback error" do
    CallbackJob.perform_later
    original = delivery { |data| data["job_class"] = "#{self.class}::OldJob" }

    assert_equal [CLOSED], deliver(original, tries: 3)
    assert_equal [3], sends.drop(1).pluck(:delay_seconds)
    assert_equal %w[queued started queued released], event_types
    warning = @diagnostics.string.lines.grep(/replacement was accepted/).sole
    refute_includes warning, "private data"
  end

  it "does not send another retry from discard_on after the first was accepted" do
    DiscardAfterRetryJob.perform_later
    run_jobs
    assert_equal [3], sends.drop(1).pluck(:delay_seconds)
  end

  it "treats jobs matching just the parent's class or ID as independent" do
    @sqs.stub_responses(:send_message_batch, successful_batch)
    ParentJob.perform_later

    assert_equal [CLOSED], deliver(delivery)
    assert_equal 4, sends.size
    assert_equal 2, sends.last.fetch(:entries).size
    assert_equal "processed", event_types.last
  end

  it "rejects a batch with a copy of the running job before serialization" do
    MixedBatchJob.perform_later
    assert_equal [CLOSED], deliver(delivery)
    assert_equal 1, sends.size
    assert_includes failure.fetch("exception_preview"), "Use retry_job to reschedule"
  end

  it "sends neither retry when serialize requests another queue" do
    NestedRetryJob.perform_later
    assert_equal [CLOSED], deliver(delivery, tries: 3)
    assert_equal 1, sends.size
    assert_match(/ActiveJob::EnqueueError: .*serialization/i, failure.fetch("exception_preview"))
  end

  it "fails the parent once when a child has an unreadable payload" do
    error = assert_raises(Queues::InvalidDispatch) do
      ReportJob.perform_later(ParentWithInvalidChildJob::INVALID_ARGUMENT)
    end
    refute_includes error.full_message, "private child value"
    assert_nil error.cause

    ParentWithInvalidChildJob.perform_later
    assert_equal [CLOSED], deliver(delivery, tries: 3)
    assert_equal 1, sends.size
    exception = failure.fetch("exception")
    assert_includes exception, Queues::InvalidDispatch.name
    refute_includes exception, "private child value"
  end

  it "keeps the original exception when SQS rejects a worker retry" do
    failed = reject_retry(FailingJob.new)
    assert_match(/RuntimeError: .*AccessDenied/, failed.fetch("exception_preview"))
    assert_includes failed.fetch("exception"), "RuntimeError: worker retry"
    assert_match(/managed_queues_test_case\.rb:\d+:in .*perform/, failed.fetch("exception"))
    assert_includes @diagnostics.string, "worker retry failed job_error=RuntimeError"
  end

  it "records a rejected Rails retry even when enqueued in another Fiber" do
    failed = reject_retry(FiberJob.new)
    assert_match(/ActiveJob::EnqueueError: .*AccessDenied/, failed.fetch("exception_preview"))
  end

  it "retries a missing class without starting a Rails attempt" do
    ReportJob.perform_later(42)
    missing = delivery { |data| data["job_class"] = "MissingReportJob" }
    assert_equal [CLOSED], deliver(missing, tries: 2)
    assert_equal [CLOSED], deliver(delivery(1), tries: 2)
    log = events
    assert_equal %w[queued queued released failed_job failed], event_types(log)
    assert_equal 0, failure(log).fetch("attempts")
  end

  private

  def assert_retry(index, queue:, delay:, worker_retries:, argument:, rails_retries:)
    request = sends.fetch(index)
    body = payload(index)
    data = body.fetch("data")

    assert_equal ["#{PREFIX}/#{queue}-lab", delay], request.values_at(:queue_url, :delay_seconds)
    assert_equal [argument], data.fetch("arguments")
    assert_equal worker_retries, body.fetch("worker_retries")
    assert_equal rails_retries, data.fetch("exception_executions").values.sum
    assert_equal RETRY_TIME.iso8601(9), data.fetch("enqueued_at")
    assert_equal (RETRY_TIME + delay).iso8601(9), data.fetch("scheduled_at")
  end

  def sqs_rejection(code, type = code)
    {
      status_code: 400,
      headers: {"content-type" => "application/x-amz-json-1.0", "x-amzn-query-error" => "#{code};Sender"},
      body: JSON.generate("__type" => type, "message" => "synthetic")
    }
  end

  def reject_retry(job)
    job.enqueue
    @sqs.stub_responses(:send_message, "AccessDenied")
    assert_equal [CLOSED], deliver(delivery, tries: 3)
    assert_equal 2, sends.size
    failure
  end
end
