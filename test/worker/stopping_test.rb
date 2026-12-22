# frozen_string_literal: true

require_relative "../support/managed_queues_test_case"

class ManagedQueuesWorkerStoppingTest < ManagedQueuesTestCase
  class InterruptedJob < ActiveJob::Base
    def perform
      raise Interrupt
    end
  end

  it "clears the job context without acknowledging an interrupt" do
    job = InterruptedJob.perform_later
    agent = start_agent([delivery])

    assert_raises(Interrupt) { worker.run }
    assert_equal %w[GET], agent.requests.map(&:first)
    assert_nil Queues::Execution.current_for(job)
  end

  it "distinguishes an empty poll from a failed poll" do
    agent = start_agent
    worker.run(max_jobs: 2)
    assert_equal [["GET", "/next", nil]], agent.requests

    agent = start_agent(next_status: 503)
    error = assert_raises(Queues::AgentError) { worker.run }
    assert_includes error.message, "HTTP 503"
    assert_equal [["GET", "/next", nil]], agent.requests
  end

  it "finishes the running job before stopping without another poll" do
    ReportJob.perform_later(42)
    agent = start_agent([delivery])
    current = worker
    stop = ->(_) { current.stop }
    ActiveSupport::Notifications.subscribed(stop, "perform_start.active_job") { current.run }

    assert_equal [42], @runs.map(&:report_id)
    assert_equal [CLOSED], agent.results
    assert_equal %w[GET POST], agent.requests.map(&:first)
  end

  it "returns a delivery received during shutdown without running it" do
    ReportJob.perform_later(42)
    current = nil
    agent = start_agent do
      current.stop
      delivery
    end
    current = worker
    current.run(max_jobs: 2)

    assert_equal [["released", 0]], agent.results
    assert_equal %w[GET POST], agent.requests.map(&:first)
    assert_empty @runs
  end

  it "finishes a poll that crosses the deadline without polling again" do
    ReportJob.perform_later(42)
    now = 100
    agent = start_agent do
      now = 103
      delivery
    end
    current = worker
    current.stub(:monotonic_time, -> { now }) { current.run(max_time: 3, max_jobs: 2) }
    assert_equal [42], @runs.map(&:report_id)
    assert_equal %w[GET POST], agent.requests.map(&:first)
  end
end
