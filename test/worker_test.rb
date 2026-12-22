# frozen_string_literal: true

require_relative "support/managed_queues_test_case"

class ManagedQueuesWorkerTest < ManagedQueuesTestCase
  class UnimplementedJob < ActiveJob::Base; end

  class StackOverflowJob < ActiveJob::Base
    def perform
      raise SystemStackError
    end
  end

  it "does not poll when the Agent is disabled" do
    agent = start_agent
    configure(enabled: false)
    assert_raises(Queues::AgentError) { worker.run }
    assert_empty agent.requests
  end

  it "rejects an invalid queue prefix before polling" do
    agent = start_agent
    configure(prefix: "http://queue.invalid:bad/q")
    assert_raises(Queues::ConfigurationError) { worker.run }
    assert_empty agent.requests
  end

  it "acknowledges each receipt before success and the next poll" do
    start_log
    job = ReportJob.perform_later(42)
    agent = start_agent([delivery, delivery(count: 2)], result_status: 204)
    results = agent_results { worker.run(max_jobs: 2) }

    get = ["GET", "/next", nil]
    post = {"messageId" => "m0", "receiptHandle" => "receipt-0-1", "status" => "processed"}
    next_post = post.merge("receiptHandle" => "receipt-0-2")
    assert_equal [get, ["POST", "/result", post], get, ["POST", "/result", next_post]], agent.requests
    assert_equal [1, 1], @runs.map(&:executions)
    assert_equal [1, 2], results.pluck(:receive_count)
    expected_result = {
      queue: "reports", job_id: job.job_id, message_id: "m0", receive_count: 2,
      requested_status: "processed", outcome: :accepted, http_status: 204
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
    FailingJob.perform_later
    assert_failed_post(422, :rejected)
    assert_failed_post(500, :unknown)
    assert_equal %w[queued started started], event_types
  end

  it "reports unavailable when the Agent disappears before the POST" do
    ReportJob.perform_later(42)
    agent = start_agent do
      File.unlink(@agent.path)
      delivery
    end

    results = agent_results { assert_raises(Queues::AgentError) { worker.run } }
    assert_equal :unavailable, results.sole.fetch(:outcome)
    assert_equal ["GET"], agent.requests.map(&:first)
  end

  class InvalidEncodingJob < ActiveJob::Base
    def perform(_payload)
      raise JSON::ParserError, "private payload\xff".b
    end
  end

  it "records the full failed payload and a readable preview after ACK" do
    start_log
    # A small event can fit in the socket buffer even if the collector starts reading too late.
    argument = "x" * 1_000_000
    InvalidEncodingJob.perform_later(argument)
    assert_equal %w[queue queued reports], events.sole.values_at("_cloud_event", "type", "queue")

    agent_results { run_jobs }
    log = events

    assert_equal %w[queued started ack failed_job failed], event_types(log)
    failed = failure(log)
    assert_equal "reports", failed.fetch("queue")
    assert_equal [1, InvalidEncodingJob.name], failed.values_at("attempts", "job_name")
    assert_equal log[1].fetch("timestamp"), failed.fetch("started_at")
    assert_match(/\A\h{8}-\h{4}-7\h{3}-[89ab]\h{3}-\h{12}\z/, failed.fetch("id"))
    assert_match(/JSON::ParserError: private payload� in .*worker_test.rb:/, failed.fetch("exception_preview"))
    assert_match(/\AJSON::ParserError: private payload�\n/, failed.fetch("exception"))
    assert_equal [argument], JSON.parse(failed.fetch("payload")).dig("data", "arguments")
  end

  {UnimplementedJob => NotImplementedError, StackOverflowJob => SystemStackError}.each do |job, error|
    it "records #{error} and runs the next job" do
      start_log
      job.perform_later
      ReportJob.perform_later(42)

      assert_equal [CLOSED, CLOSED], run_jobs(2, tries: 1)
      assert_equal [42], @runs.map(&:report_id)
      assert_equal 2, sends.size
      assert_match(/\A#{error}\b/, failure.fetch("exception_preview"))
    end
  end

  it "reports a failed_job publish error once and runs the next job" do
    reports = []
    subscriber = Object.new
    subscriber.define_singleton_method(:report) do |error, **options|
      reports << [error, options]
      raise "subscriber failed"
    end
    ActiveSupport.error_reporter.subscribe(subscriber)

    @env["LARAVEL_CLOUD_LOG_SOCKET"] = "/tmp/missing-#{SecureRandom.hex(8)}.sock"
    configure
    job = FailingJob.perform_later("secret argument")
    ReportJob.perform_later(43)

    assert_equal [CLOSED, CLOSED], run_jobs(2)
    assert_equal [43], @runs.map(&:report_id)
    assert_equal 2, sends.size

    assert_equal 1, reports.size
    error, options = reports.first
    assert_instance_of Queues::FailedJobPublishError, error
    assert_nil error.cause
    assert_equal [true, :error, "managed_queues"], options.values_at(:handled, :severity, :source)
    context = options.fetch(:context)
    assert_equal [FailingJob.name, job.job_id, "m0", "reports"],
                 context.values_at(:job_class, :job_id, :message_id, :queue)
    assert_equal ["RuntimeError", "Errno::ENOENT"], context.values_at(:job_error_class, :publish_error_class)
    refute_match(/worker retry|secret argument|receipt-/, "#{error.full_message} #{context.inspect}")

    warning = @diagnostics.string.scrub.lines.grep(/could not send failed_job event/).sole
    assert_includes warning, "job_id=#{job.job_id.inspect}"
    assert_includes warning, 'message_id="m0"'
    refute_match(/worker retry|secret argument|receipt-/, warning)
  ensure
    ActiveSupport.error_reporter.unsubscribe(subscriber)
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
