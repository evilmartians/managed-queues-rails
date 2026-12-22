# frozen_string_literal: true

require_relative "support/managed_queues_test_case"

class BatchEnqueueTest < ManagedQueuesTestCase
  class SerializationRefusedJob < ReportJob
    def serialize
      raise ActiveJob::EnqueueError, "application serialization failed"
    end
  end

  class GroupedReportJob < ReportJob
    fair_group { "tenant-#{arguments.first}" }
  end

  it "batches by physical queue, keeping each queue's order" do
    @sqs.stub_responses(:send_message_batch, successful_batch)
    jobs = [GroupedReportJob.new(0), GroupedReportJob.new(1)] + (2...12).map { |id| ReportJob.new(id) }
    other = ReportJob.new(42).set(queue: "other")

    Time.stub(:now, Time.utc(2026, 1, 1)) do
      jobs.first.set(wait: 60)
      ActiveJob.perform_all_later(*jobs.first(2), other, *jobs.drop(2))
    end
    first_two = sends.first.fetch(:entries).first(2)
    assert_equal [60, nil], first_two.pluck(:delay_seconds)
    assert_equal %w[tenant-0 tenant-1], first_two.pluck(:message_group_id)
    assert_equal ["#{PREFIX}/reports-lab", "#{PREFIX}/reports-lab", "#{PREFIX}/other-lab"], sends.pluck(:queue_url)
    assert_equal [10, 2, 1], sends.pluck(:entries).map(&:size)
    entries = sends.pluck(:entries).flatten
    ids = entries.map { |entry| JSON.parse(entry.fetch(:message_body)).dig("data", "arguments", 0) }
    assert_equal [*(0...12), 42], ids
  end

  it "validates later jobs before sending the first one" do
    start_log
    first = ReportJob.new(1)
    late = ReportJob.new(2).set(wait: 1.hour)

    assert_raises(Queues::InvalidDispatch) { ActiveJob.perform_all_later(first, late) }
    assert_raises(ActiveJob::EnqueueError) { ActiveJob.perform_all_later(first, SerializationRefusedJob.new(2)) }
    assert_raises(Queues::InvalidDispatch) { ActiveJob.perform_all_later(first, ReportJob.new("x" * 1_048_576)) }
    invalid = ReportJob.new(2).set(queue: "")
    assert_raises(Queues::InvalidDispatch) { ActiveJob.perform_all_later(first, invalid) }

    assert_empty sends
    assert_empty events
  end

  it "clears previous results before validating a batch of reused jobs" do
    jobs = [ReportJob.new(1), ReportJob.new(2), ReportJob.new(3)]
    @sqs.stub_responses(:send_message_batch, successful_batch, successful_batch, "AccessDenied")
    ActiveJob.perform_all_later(jobs)

    ActiveJob.perform_all_later(jobs.first)
    body = sends.last.fetch(:entries).sole.fetch(:message_body)
    assert_nil JSON.parse(body).dig("data", "provider_job_id")

    ActiveJob.perform_all_later(jobs.last)
    assert_instance_of ActiveJob::EnqueueError, jobs.last.enqueue_error

    jobs.first.set(wait: 1.hour)
    assert_raises(Queues::InvalidDispatch) { ActiveJob.perform_all_later(jobs) }
    assert_equal 3, sends.size
    jobs.each do |job|
      refute_predicate job, :successfully_enqueued?
      assert_nil job.provider_job_id
      assert_nil job.enqueue_error
    end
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

  it "skips the rest of a FIFO queue after a partial rejection" do
    fifo = Array.new(12) { |index| ReportJob.new(index).set(queue: "orders.fifo") }
    other = ReportJob.new(42).set(queue: "other.fifo")
    fifo.last.provider_job_id = "previous"
    partial = lambda do |context|
      first, *rest = context.params.fetch(:entries)
      {
        failed: [{id: first.fetch(:id), code: "InvalidMessageContents", sender_fault: true}],
        successful: rest.map { |entry| batch_success(entry, "accepted") }
      }
    end
    @sqs.stub_responses(:send_message_batch, partial, successful_batch)

    ActiveJob.perform_all_later(fifo + [other])

    assert_equal ["#{PREFIX}/orders-lab.fifo", "#{PREFIX}/other-lab.fifo"], sends.pluck(:queue_url)
    assert_equal fifo[1, 9], fifo.select(&:successfully_enqueued?)
    assert_predicate other, :successfully_enqueued?
    assert_nil fifo.last.provider_job_id
    fifo.last(2).each do |job|
      assert_instance_of ActiveJob::EnqueueError, job.enqueue_error
      assert_includes job.enqueue_error.message, "skipped"
    end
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
          id: second.fetch(:id), code: "InvalidMessageContents", sender_fault: true, message: "private payload"
        }]
      }
    end)
    counts = []
    listener = ->(event) { counts << event.payload.fetch(:enqueued_count) }

    ActiveSupport::Notifications.subscribed(listener, "enqueue_all.active_job") do
      ActiveJob.perform_all_later(jobs)
    end
    assert_equal [true, false, true], jobs.map(&:successfully_enqueued?)
    assert_equal ["first", nil, "third"], jobs.map(&:provider_job_id)
    errors = jobs.map(&:enqueue_error)
    assert_nil errors.first
    assert_instance_of ActiveJob::EnqueueError, errors[1]
    assert_includes errors[1].message, "InvalidMessageContents"
    refute_includes errors[1].message, "private payload"
    assert_equal [2], counts
    assert_equal %w[queued queued], event_types
  end
end
