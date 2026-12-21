# frozen_string_literal: true

require_relative "support/managed_queues_test_case"

class ManagedQueuesWorkerTest < ManagedQueuesTestCase
  class BrokenJob < ActiveJob::Base
    def perform(*)
      provider_job_id.replace("redacted")
      job_id.replace("redacted")
      raise JSON::ParserError, "private payload\xff".b
    end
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

  it "acknowledges each receipt before success and the next poll" do
    start_log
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
    log = events
    assert_equal %w[queued started ack processed started ack processed], event_types(log)
    assert_instance_of Integer, log.last.fetch("duration_ms")
  end

  it "stops after one unconfirmed POST without a terminal event" do
    start_log
    ReportJob.perform_later(42)
    assert_failed_post(:drop, :unknown)
    assert_equal [42], @runs.map(&:report_id)
    assert_equal %w[queued started], event_types
  end

  it "distinguishes rejection from a server error without publishing failure" do
    start_log
    BrokenJob.perform_later
    assert_failed_post(422, :rejected)
    assert_failed_post(500, :unknown)
    assert_equal %w[queued started started], event_types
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

  it "records the job error after ACK with a readable preview" do
    start_log
    BrokenJob.perform_later
    agent_results { run_jobs }
    log = events

    assert_equal %w[queued started ack failed_job failed], event_types(log)
    assert_equal %w[queue queued reports], log.first.values_at("_cloud_event", "type", "queue")
    failed = failure(log)
    assert_equal "reports", failed.fetch("queue")
    assert_equal [1, BrokenJob.name, log[1].fetch("timestamp")], failed.values_at("attempts", "job_name", "started_at")
    assert_match(/\A\h{8}-\h{4}-7\h{3}-[89ab]\h{3}-\h{12}\z/, failed.fetch("id"))
    assert_match(/JSON::ParserError: private payload� in .*worker_test.rb:/, failed.fetch("exception_preview"))
    assert_match(/\AJSON::ParserError: private payload�\n/, failed.fetch("exception"))
  end

  it "finishes once when the log socket and a subscriber fail" do
    @env["LARAVEL_CLOUD_LOG_SOCKET"] = "/tmp/missing-#{SecureRandom.hex(8)}.sock"
    configure
    job = BrokenJob.perform_later("secret argument")
    ReportJob.perform_later(43)
    listener = lambda do |event|
      event.payload.fetch(:job_id).replace("redacted")
      raise "subscriber failed"
    end
    results = ActiveSupport::Notifications.subscribed(listener, RESULT_EVENT) { run_jobs(2) }

    assert_equal [CLOSED, CLOSED], results
    assert_equal [43], @runs.map(&:report_id)
    assert_equal 2, sends.size
    warning = @diagnostics.string.scrub.lines.grep(/could not send failed_job event/).sole
    assert_includes warning, "job_id=#{job.job_id.inspect}"
    assert_includes warning, 'message_id="m0"'
    refute_match(/private payload|secret argument|receipt-/, warning)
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
