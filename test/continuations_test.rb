# frozen_string_literal: true

require_relative "support/managed_queues_test_case"

if ActiveJob.gem_version >= Gem::Version.new("8.1")
  class ManagedQueuesContinuationsTest < ManagedQueuesTestCase
    class ExportJob < ActiveJob::Base
      include ActiveJob::Continuable

      STEPS = []

      def perform(fail_once = false)
        step(:collect) { STEPS << :collect }
        step(:publish, start: 0) do |batch|
          STEPS << [batch.cursor, resumptions]
          batch.advance!
          raise "interrupted" if fail_once && executions == 1
        end
      end
    end

    class LimitedJob < ExportJob
      self.max_resumptions = 0
    end

    before do
      ExportJob::STEPS.clear
    end

    it "resumes at the saved cursor on another worker after a stop" do
      job = ExportJob.perform_later
      agent = start_agent([delivery(retries: 1)])
      current = worker
      stop = ->(event) { current.stop if event.payload[:step].name == :publish }
      ActiveSupport::Notifications.subscribed(stop, "step_started.active_job") { current.run }

      assert_equal [CLOSED], agent.results
      assert_equal [job.job_id, 1], payload(1).values_at("uuid", "worker_retries")
      assert_equal [CLOSED], deliver(delivery(1))
      assert_equal [:collect, [0, 0], [1, 1]], ExportJob::STEPS
      assert_equal 2, sends.size
    end

    it "skips the completed step and resumes after an error" do
      ExportJob.perform_later(true)
      assert_equal [CLOSED, CLOSED], run_jobs(2)
      assert_equal [:collect, [0, 0], [1, 1]], ExportJob::STEPS
      assert_equal 2, sends.size
    end

    it "does not spend worker retries after the resumption limit" do
      start_log
      LimitedJob.perform_later(true)
      assert_equal [CLOSED], run_jobs(tries: 3)
      assert_equal 1, sends.size
      assert_includes failure.fetch("exception_preview"), ActiveJob::Continuation::ResumeLimitError.name
    end

    it "rejects inherited Continuations on both FIFO send and receive" do
      assert_raises(Queues::InvalidDispatch) { LimitedJob.set(queue: "orders.fifo").perform_later }
      LimitedJob.perform_later
      assert_equal [CLOSED], deliver(delivery.merge("queueUrl" => "#{PREFIX}/orders-lab.fifo"), tries: 3)
      assert_empty ExportJob::STEPS
      assert_equal 1, sends.size
    end
  end
end
