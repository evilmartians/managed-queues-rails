# frozen_string_literal: true

require_relative "support/managed_queues_test_case"

class ManagedQueuesEnqueueTest < ManagedQueuesTestCase
  it "sends the serialized job to the physical queue with both IDs" do
    job = ReportJob.perform_later(42)

    assert_equal "#{PREFIX}/reports-lab", sends.sole.fetch(:queue_url)
    assert_equal "sent-id", job.provider_job_id
    assert_equal [job.job_id, ReportJob.name], payload.values_at("uuid", "displayName")
    assert_equal [job.job_id, [42]], payload.fetch("data").values_at("job_id", "arguments")
  end

  it "rounds up fractional delays and accepts exactly 900 serialized seconds" do
    now = Time.utc(2026, 1, 1) + Rational(102, 1_000_000_000)
    Time.stub(:now, now) do
      ReportJob.set(wait_until: now + 900).perform_later(42)
      ReportJob.set(wait: 0.4).perform_later(43)
      ReportJob.set(wait_until: now - 1).perform_later(44)
      late = now + 900 + Rational(1, 1_000_000_000)
      assert_raises(Queues::InvalidDispatch) { ReportJob.set(wait_until: late).perform_later(44) }
    end

    assert_equal [900, 1, nil], sends.pluck(:delay_seconds)
    assert_equal (now + 900).iso8601(9), payload.dig("data", "scheduled_at")
    Time.stub(:now, now) { run_jobs }
    assert_equal [42], @runs.map(&:report_id)
  end

  it "keeps the explicit enqueue_at deadline when the clock advances during serialization" do
    now = Time.utc(2026, 1, 1)
    due = now + 5
    job = ReportJob.new(42)
    snapshot = Time.stub(:now, now) { job.serialize }
    Time.stub(:now, now + 2) do
      job.stub(:serialize, snapshot) { ReportJob.queue_adapter.enqueue_at(job, due.to_f) }
    end
    assert_equal due.iso8601(9), payload.dig("data", "scheduled_at")
    assert_equal 5, sends.sole.fetch(:delay_seconds)
  end

  it "returns an enqueue error without publishing queued on network failure" do
    start_log
    @sqs.stub_responses(:send_message, Seahorse::Client::NetworkingError.new(SocketError.new))
    job = ReportJob.new(42)
    assert_same false, job.enqueue
    assert_instance_of Seahorse::Client::NetworkingError, job.enqueue_error.cause
    assert_empty events
  end
end
