# frozen_string_literal: true

require_relative "support/managed_queues_test_case"

class ManagedQueuesRetryTest < ManagedQueuesTestCase
  class MixedJob < ReportJob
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

  it "keeps Rails changes across a move but restores worker inputs until exhaustion" do
    start_log
    job = MixedJob.perform_later("tags" => ["original"])
    assert_equal [CLOSED] * 4, run_jobs(5, tries: 4, backoff: 7)

    assert_equal [1, 2, 3, 4], @runs.map(&:executions)
    assert_equal [job.job_id], @runs.map(&:job_id).uniq
    assert_equal %w[m0 m1 m2 m3], @runs.map(&:provider_job_id)
    retries = sends.drop(1)
    assert_equal [7, 11, 7], retries.pluck(:delay_seconds)
    assert_equal(%w[reports-lab slow-lab slow-lab], retries.map { |send| File.basename(send.fetch(:queue_url)) })

    worker_retry, rails_move, last_retry = (1..3).map { |index| payload(index) }
    assert_equal [1, 1, 2], [worker_retry, rails_move, last_retry].pluck("worker_retries")
    assert_equal ["original"], worker_retry.dig("data", "arguments", 0, "tags")
    assert_equal ["original-2"], rails_move.dig("data", "arguments", 0, "tags")
    assert_equal ["original-2"], last_retry.dig("data", "arguments", 0, "tags")
    assert_equal [1], last_retry.dig("data", "exception_executions").values

    failed_data = JSON.parse(failure.fetch("payload")).fetch("data")
    assert_equal ["original-2"], failed_data.dig("arguments", 0, "tags")
    assert_equal 2, failed_data.fetch("app_attempt")
  end

  it "allows a corrected destination after a confirmed rejection" do
    RetryTwiceJob.perform_later
    @sqs.stub_responses(:send_message, "AccessDenied", { message_id: "accepted" })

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
    assert_equal 2, events.pluck("exception_preview").grep(/AccessDenied/).size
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
