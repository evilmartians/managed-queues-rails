# frozen_string_literal: true

require_relative "support/managed_queues_test_case"

class ManagedQueuesEnqueueTest < ManagedQueuesTestCase
  it "sends a job with both IDs to the literal default queue when Rails uses another default" do
    job = ReportJob.new(42)
    job.queue_name = :default
    ReportJob.stub(:default_queue_name, "application") { job.enqueue }

    assert_equal "#{PREFIX}/default-lab", sends.sole.fetch(:queue_url)
    assert_equal "sent-id", job.provider_job_id
    body = payload
    assert_equal [job.job_id, ReportJob.name], body.values_at("uuid", "displayName")
    assert_equal job.job_id, body.dig("data", "job_id")
  end

  it "rejects an invalid queue prefix before sending a job or batch" do
    prefix = "//queue.invalid/q"
    configure(prefix:)
    error = assert_raises(Queues::ConfigurationError) { ReportJob.perform_later(42) }
    refute_includes error.message, prefix

    configure(prefix: "https:///queue")
    assert_raises(Queues::ConfigurationError) { ActiveJob.perform_all_later(ReportJob.new(42)) }
    assert_empty sends
  end

  it "rounds up fractional delays and leaves the full 900-second wait to SQS" do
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
  end

  it "uses the explicit enqueue_at deadline for an unscheduled job" do
    now = Time.utc(2026, 1, 1)
    due = now + 5
    job = ReportJob.new(42)
    Time.stub(:now, now) { job.queue_adapter.enqueue_at(job, due.to_f) }

    assert_equal due.iso8601(9), payload.dig("data", "scheduled_at")
    assert_equal 5, sends.sole.fetch(:delay_seconds)
  end

  it "reports the latest enqueue result when reusing a job" do
    start_log
    failure = Seahorse::Client::NetworkingError.new(SocketError.new)
    @sqs.stub_responses(:send_message, {message_id: "first"}, failure, {message_id: "next"})

    job = ReportJob.perform_later(42)
    assert_same false, job.enqueue
    assert_instance_of Seahorse::Client::NetworkingError, job.enqueue_error.cause
    assert_nil job.provider_job_id
    assert_equal ["queued"], event_types

    assert_same job, job.enqueue
    assert_nil job.enqueue_error
    assert_equal "next", job.provider_job_id
  end
end
