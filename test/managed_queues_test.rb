# frozen_string_literal: true

require_relative "support/managed_queues_test_case"

class ManagedQueuesTest < ManagedQueuesTestCase
  class BrokenJob < ActiveJob::Base
    def perform(*)
      provider_job_id.replace("redacted")
      job_id.replace("redacted")
      raise JSON::ParserError, "private payload\xff".b
    end
  end

  it "sends the serialized job to the physical queue with both IDs" do
    job = ReportJob.perform_later(42)

    assert_equal "#{PREFIX}/reports-lab", sends.sole.fetch(:queue_url)
    assert_equal "sent-id", job.provider_job_id
    assert_equal [job.job_id, ReportJob.name], payload.values_at("uuid", "displayName")
    assert_equal [job.job_id, [42]], payload.fetch("data").values_at("job_id", "arguments")
  end

  it "does not poll when the Agent is disabled" do
    agent = start_agent
    configure(enabled: false)
    assert_raises(Queues::AgentError) { worker.run }
    assert_empty agent.requests
  end

  it "does not send or poll when the queue prefix is invalid" do
    agent = start_agent
    configure(prefix: "///")
    assert_raises(Queues::ConfigurationError) { ReportJob.perform_later(42) }
    assert_raises(Queues::ConfigurationError) { worker.run }
    assert_empty sends
    assert_empty agent.requests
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

  it "returns an enqueue error on network failure" do
    @sqs.stub_responses(:send_message, Seahorse::Client::NetworkingError.new(SocketError.new))
    job = ReportJob.new(42)
    assert_same false, job.enqueue
    assert_instance_of Seahorse::Client::NetworkingError, job.enqueue_error.cause
  end

  it "acknowledges each receipt before success and the next poll" do
    job = ReportJob.perform_later(42)
    agent = start_agent([delivery, delivery(count: 2)], result_status: 204)
    results = agent_results { worker.run(max_jobs: 2) }

    get = ["GET", "/next", nil]
    post = { "messageId" => "m0", "receiptHandle" => "receipt-0-1", "status" => "processed" }
    next_post = post.merge("receiptHandle" => "receipt-0-2")
    assert_equal [get, ["POST", "/result", post], get, ["POST", "/result", next_post]], agent.requests
    assert_equal [1, 1], @runs.map(&:executions)
    assert_equal [1, 2], results.pluck(:receive_count)
    expected_result = {
      queue: "reports", job_id: job.job_id, message_id: "m0", receive_count: 2,
      requested_status: "processed", outcome: :accepted, http_status: 204,
    }
    assert_equal expected_result, results.last.except(:duration_ms)
    assert_operator results.last.fetch(:duration_ms), :>=, 0
  end

  it "stops after one unconfirmed POST" do
    ReportJob.perform_later(42)
    assert_failed_post(:drop, :unknown)
    assert_equal [42], @runs.map(&:report_id)
  end

  it "distinguishes rejection from a server error" do
    BrokenJob.perform_later
    assert_failed_post(422, :rejected)
    assert_failed_post(500, :unknown)
  end

  it "reports unavailable when the Agent disappears before the POST" do
    ReportJob.perform_later(42)
    start_agent([delivery])
    agent = Queues::Agent.new(Queues::Configuration.new(@env))
    item = agent.next_message
    @agent.close
    @agent = nil
    results = agent_results { assert_raises(Queues::AgentError) { agent.report_delivery(item, job_id: nil) } }
    assert_equal :unavailable, results.sole.fetch(:outcome)
  end

  private

  def assert_failed_post(status, outcome)
    agent = start_agent([delivery], result_status: status)
    results = agent_results { assert_raises(Queues::AgentError) { worker.run } }
    http_status = status unless status == :drop
    assert_equal [outcome, http_status], results.sole.values_at(:outcome, :http_status)
    assert_equal %w[GET POST], agent.requests.map(&:first)
  end
end
