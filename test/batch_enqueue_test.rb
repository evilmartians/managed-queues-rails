# frozen_string_literal: true

require_relative "support/managed_queues_test_case"

class BatchEnqueueTest < ManagedQueuesTestCase
  class SerializationRefusedJob < ReportJob
    def serialize
      raise ActiveJob::EnqueueError, "application serialization failed"
    end
  end

  it "batches by physical queue, keeping each queue's order" do
    @sqs.stub_responses(:send_message_batch, successful_batch)
    jobs = Array.new(12) { |index| ReportJob.new(index) }
    other = ReportJob.new(42).set(queue: "other")

    Time.stub(:now, Time.utc(2026, 1, 1)) do
      jobs.first.set(wait: 60)
      ActiveJob.perform_all_later(*jobs.first(2), other, *jobs.drop(2))
    end
    assert_equal [60, nil], sends.first.fetch(:entries).first(2).pluck(:delay_seconds)
    assert_equal ["#{PREFIX}/reports-lab", "#{PREFIX}/reports-lab", "#{PREFIX}/other-lab"], sends.pluck(:queue_url)
    assert_equal [10, 2, 1], sends.pluck(:entries).map(&:size)
    assert (jobs + [other]).all?(&:successfully_enqueued?)
    arguments = sends.flat_map { |request| request.fetch(:entries) }.map do |entry|
      JSON.parse(entry.fetch(:message_body)).dig("data", "arguments")
    end
    assert_equal [*(0...12), 42], arguments.flatten
  end

  it "validates later jobs before sending the first one" do
    start_log
    first = ReportJob.new(1)
    late = ReportJob.new(2).set(wait: 1.hour)

    assert_raises(Queues::InvalidDispatch) { ActiveJob.perform_all_later(first, late) }
    assert_raises(ActiveJob::EnqueueError) { ActiveJob.perform_all_later(first, SerializationRefusedJob.new(2)) }
    assert_raises(Queues::InvalidDispatch) { ActiveJob.perform_all_later(first, ReportJob.new("x" * 1_048_576)) }
    assert_empty sends
    assert_empty events
  end

  it "splits a queue's batch when the serialized bodies would exceed the byte limit" do
    @sqs.stub_responses(:send_message_batch, successful_batch)
    body = "é" * 280_000

    ActiveJob.perform_all_later(ReportJob.new(body), ReportJob.new(body))

    assert_equal [1, 1], sends.pluck(:entries).map(&:size)
  end

  it "uses one SDK attempt and continues with later batches after losing one response" do
    configure(sqs: nil)
    lost = Seahorse::Client::NetworkingError.new(EOFError.new)
    @sqs.stub_responses(:send_message_batch, successful_batch, lost, successful_batch)
    jobs = Array.new(21) { |index| ReportJob.new(index) }

    client = lambda do |**config|
      assert_equal [1, 0], config.values_at(:max_attempts, :retry_limit)
      @sqs
    end
    Aws::SQS::Client.stub(:new, client) { ActiveJob.perform_all_later(jobs) }

    assert_equal [10, 10, 1], sends.pluck(:entries).map(&:size)
    assert_equal jobs.first(10) + jobs.last(1), jobs.select(&:successfully_enqueued?)
    assert_equal [ActiveJob::EnqueueError], jobs[10...20].map { |job| job.enqueue_error.class }.uniq
  end

  it "reports mixed outcomes by entry ID and counts only confirmed jobs" do
    start_log
    jobs = [ReportJob.new(1), ReportJob.new(2), ReportJob.new(3)]
    jobs.first.enqueue_error = ActiveJob::EnqueueError.new("previous")
    jobs[1].provider_job_id = "previous"
    jobs[1].successfully_enqueued = true
    @sqs.stub_responses(:send_message_batch, lambda do |context|
      first, second, third = context.params.fetch(:entries)
      {
        successful: [batch_success(third, "third"), batch_success(first, "first")],
        failed: [{
          id: second.fetch(:id), code: "InvalidMessageContents", sender_fault: true, message: "private payload",
        }],
      }
    end)
    counts = []
    listener = ->(event) { counts << event.payload.fetch(:enqueued_count) }

    ActiveSupport::Notifications.subscribed(listener, "enqueue_all.active_job") do
      assert_nil ActiveJob.perform_all_later(jobs)
    end
    assert_equal [true, false, true], jobs.map(&:successfully_enqueued?)
    assert_equal ["first", nil, "third"], jobs.map(&:provider_job_id)
    errors = jobs.map(&:enqueue_error)
    assert_nil errors.first
    assert_instance_of ActiveJob::EnqueueError, errors[1]
    assert_includes errors[1].message, "InvalidMessageContents"
    refute_includes errors[1].message, "private payload"
    assert_nil errors.last
    assert_equal [2], counts
    assert_equal %w[queued queued], event_types
  end
end
