# frozen_string_literal: true

require_relative "../support/managed_queues_test_case"

class ManagedQueuesDeliveryLimitsTest < ManagedQueuesTestCase
  START = Time.utc(2026, 1, 1)

  class DelayedJob < ReportJob
    discard_on LaravelCloud::ManagedQueues::InvalidDispatch

    def perform(delay)
      super
      retry_job(wait: delay) if executions == 1
    end
  end

  it "caps the send at 900 seconds and waits for the twelve-hour deadline" do
    Time.stub(:now, START) do
      DelayedJob.perform_later(43_200)
      assert_equal [CLOSED], run_jobs
    end
    assert_equal 900, sends.last.fetch(:delay_seconds)
    assert_equal (START + 43_200).iso8601(9), payload(1).dig("data", "scheduled_at")

    early = delivery(1, count: 2)
    agent = start_agent([early])
    Time.stub(:now, START + 900.1) { worker.run(max_jobs: 1) }
    release = early.slice("messageId", "receiptHandle").merge("status" => "released", "delay" => 42_300)
    assert_equal ["POST", "/result", release], agent.requests.last
    assert_equal [1], @runs.map(&:executions)

    Time.stub(:now, START + 43_200) { deliver(delivery(1, count: 3)) }
    assert_equal [1, 2], @runs.map(&:executions)
    assert_equal 2, sends.size
  end

  it "fails an excessive delay even when discard_on handles the error" do
    start_log
    DelayedJob.perform_later(43_201)
    assert_equal [CLOSED], run_jobs(tries: 3)
    assert_includes failure.fetch("exception_preview"), Queues::InvalidDispatch.name
    assert_equal 1, sends.size
  end

  it "closes a fourth long delivery before its deadline without performing it" do
    ReportJob.perform_later(42)
    deadline = START + 901
    item = delivery(count: 4) do |data|
      data.merge!("enqueued_at" => START.iso8601, "scheduled_at" => deadline.iso8601)
    end

    Time.stub(:now, deadline - 1) { assert_equal [CLOSED], deliver(item, tries: 4) }
    assert_empty @runs
    assert_equal 1, sends.size
  end

  it "preserves progress and resets the retry budget and schedule in Failed Jobs" do
    start_log
    job = ReportJob.perform_later(42)
    continuation = { "completed" => ["collect"], "current" => ["publish", 7] }
    item = delivery(count: 3, retries: 2) do |data|
      data.merge!("enqueued_at" => START.iso8601, "scheduled_at" => (START + 10).iso8601,
                  "executions" => 6, "exception_executions" => { "error" => 1 },
                  "continuation" => continuation, "resumptions" => 3)
    end
    Time.stub(:now, START + 10) { assert_equal [CLOSED], deliver(item, tries: 4) }
    assert_empty @runs
    assert_equal 1, sends.size
    failed = failure
    assert_equal 6, failed.fetch("attempts")
    assert_includes failed.fetch("exception_preview"), Queues::DeliveryLimitExceeded.name
    replay = JSON.parse(failed.fetch("payload"))
    refute replay.key?("worker_retries")
    data = replay.fetch("data")
    assert_equal [0, {}, nil, 3], data.values_at("executions", "exception_executions", "scheduled_at", "resumptions")
    assert_equal continuation, data.fetch("continuation")

    retry_item = delivery.merge(
      "messageId" => "replay", "receiptHandle" => "new-receipt", "body" => failed.fetch("payload")
    )
    assert_equal [CLOSED], deliver(retry_item)
    run = @runs.sole.to_h
    assert_equal [42, 1, job.job_id, "replay"], run.values_at(:report_id, :executions, :job_id, :provider_job_id)
  end
end
