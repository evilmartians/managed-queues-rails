# frozen_string_literal: true

require_relative "support/managed_queues_test_case"

class ManagedQueuesJobRetriesTest < ManagedQueuesTestCase
  class MixedJob < ReportJob
    include LaravelCloud::ManagedQueues::MessageAttributes

    message_group_id { arguments.first.fetch("tags").first }
    retry_on ArgumentError, wait: 11, jitter: 0, attempts: 2, queue: "slow"

    def perform(report)
      super
      report.fetch("tags").first << "-#{executions}"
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

      self.class.perform_later(true)
      report_with_same_id(42).enqueue
      ActiveJob.perform_all_later(self.class.new(true), report_with_same_id(43))
      mixed = [self.class.new(true), dup]
      mixed.each do |job|
        job.define_singleton_method(:serialize) { raise "Mixed batch entry was serialized" }
      end
      ActiveJob.perform_all_later(mixed)
    end

    private

    def report_with_same_id(report_id)
      report = ManagedQueuesTestCase::ReportJob.new(report_id)
      report.job_id = job_id
      report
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

  class FiberJob < ActiveJob::Base
    retry_on RuntimeError, wait: 0, attempts: 3
    around_enqueue { |_, enqueue| Fiber.new { enqueue.call }.resume }

    def perform
      raise "retry"
    end
  end

  it "keeps Rails changes across a move and restores worker inputs until Rails retries are exhausted" do
    start_log
    enqueued_at = Time.utc(2026, 1, 1)
    retry_at = enqueued_at + 30
    job = Time.stub(:now, enqueued_at) { MixedJob.perform_later("tags" => ["original"]) }
    Time.stub(:now, retry_at) do
      assert_equal [CLOSED] * 4, run_jobs(4, tries: 4, backoff: 7)
    end

    assert_equal [1, 2, 3, 4], @runs.map(&:executions)
    assert_equal [job.job_id], @runs.map(&:job_id).uniq
    assert_equal %w[m0 m1 m2 m3], @runs.map(&:provider_job_id)
    assert_equal [["#{PREFIX}/reports-lab", 7], ["#{PREFIX}/slow-lab", 11], ["#{PREFIX}/slow-lab", 7]],
                 sends.drop(1).pluck(:queue_url, :delay_seconds)
    assert_equal ["original"] * 4, sends.pluck(:message_group_id)

    first_worker_retry, rails_move, last_worker_retry = (1..3).map { |index| payload(index) }
    assert_equal [1, 1, 2], [first_worker_retry, rails_move, last_worker_retry].pluck("worker_retries")
    assert_equal ["original"], first_worker_retry.dig("data", "arguments", 0, "tags")
    assert_equal ["original-2"], rails_move.dig("data", "arguments", 0, "tags")
    assert_equal ["original-2"], last_worker_retry.dig("data", "arguments", 0, "tags")
    assert_equal [1], last_worker_retry.dig("data", "exception_executions").values
    [first_worker_retry, last_worker_retry].each do |retry_body|
      assert_equal [retry_at.iso8601(9), (retry_at + 7).iso8601(9)],
                   retry_body.fetch("data").values_at("enqueued_at", "scheduled_at")
    end
    assert_equal (retry_at + 11).iso8601(9), rails_move.dig("data", "scheduled_at")

    failed = failure
    assert_includes failed.fetch("exception_preview"), "ArgumentError"
    failed_data = JSON.parse(failed.fetch("payload")).fetch("data")
    assert_equal ["original-2"], failed_data.dig("arguments", 0, "tags")
    assert_equal 2, failed_data.fetch("app_attempt")
  end

  it "allows a corrected destination after a confirmed rejection" do
    RetryTwiceJob.perform_later
    @sqs.stub_responses(:send_message, "AccessDenied", {message_id: "accepted"})

    assert_equal [CLOSED], run_jobs(tries: 3)
    assert_equal 3, sends.size
    assert_equal "#{PREFIX}/later-lab", sends.last.fetch(:queue_url)
  end

  it "keeps the first replacement despite a class alias and a callback error" do
    start_log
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

  it "allows new children during perform but refuses to batch the running job" do
    start_log
    @sqs.stub_responses(:send_message_batch, successful_batch)
    parent = ParentJob.perform_later
    run_jobs
    assert_equal 4, sends.size
    refute_equal parent.job_id, payload(1).dig("data", "job_id")
    assert_equal parent.job_id, payload(2).dig("data", "job_id")
    children = sends.last.fetch(:entries).map { |entry| JSON.parse(entry.fetch(:message_body)).fetch("data") }
    assert_equal [ParentJob.name, ReportJob.name], children.pluck("job_class")
    refute_equal parent.job_id, children.first.fetch("job_id")
    assert_equal parent.job_id, children.last.fetch("job_id")
    assert_includes failure.fetch("exception_preview"), Queues::InvalidDispatch.name
  end

  it "sends neither retry when serialize requests another queue" do
    start_log
    NestedRetryJob.perform_later
    assert_equal [CLOSED], run_jobs(tries: 3)
    assert_equal 1, sends.size
    assert_includes failure.fetch("exception_preview"), "ActiveJob::EnqueueError"
  end

  it "closes rejected worker and Rails retries, including across Fibers" do
    start_log
    MixedJob.perform_later("tags" => ["original"])
    FiberJob.perform_later
    @sqs.stub_responses(:send_message, "AccessDenied")

    assert_equal [CLOSED, CLOSED], run_jobs(2, tries: 3)
    assert_equal 4, sends.size
    failures = events.select { |event| event["_cloud_event"] == "failed_job" }
    assert_equal 2, failures.size
    worker_failure, rails_failure = failures
    assert_match(/RuntimeError: .*AccessDenied/, worker_failure.fetch("exception_preview"))
    assert_includes worker_failure.fetch("exception"), "RuntimeError: worker retry"
    assert_match(/job_retries_test\.rb:\d+:in .*perform/, worker_failure.fetch("exception"))
    assert_match(/ActiveJob::EnqueueError: .*AccessDenied/, rails_failure.fetch("exception_preview"))
    assert_includes @diagnostics.string, "worker retry failed job_error=RuntimeError"
  end

  it "retries a missing class without starting a Rails attempt" do
    start_log
    ReportJob.perform_later(42)
    missing = delivery { |data| data["job_class"] = "MissingReportJob" }
    assert_equal [CLOSED], deliver(missing, tries: 2)
    assert_equal [CLOSED], deliver(delivery(1), tries: 2)
    log = events
    assert_equal %w[queued queued released failed_job failed], event_types(log)
    assert_equal 0, failure(log).fetch("attempts")
    assert_equal 2, sends.size
  end
end
