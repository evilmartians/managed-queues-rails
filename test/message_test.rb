# frozen_string_literal: true

require_relative "test_helper"

class ManagedQueuesMessageTest < Minitest::Spec
  Queues = LaravelCloud::ManagedQueues
  class ExportJob < ActiveJob::Base
    class SendJob < ActiveJob::Base; end
  end

  class ExportJobV2 < ExportJob; end

  it "rejects invalid job data" do
    invalid = {"queue_name" => "", "job_class" => nil, "enqueued_at" => false, "job_id" => 42, "arguments" => "invalid",
               "exception_executions" => []}
    invalid.each do |field, value|
      assert_raises(Queues::InvalidDelivery, field) { decode(field => value) }
    end
    [nil, -1, "1"].each do |count|
      assert_raises(Queues::InvalidDelivery) { decode({}, "worker_retries" => count) }
    end
  end

  it "rejects valid JSON beyond the parser's 100-level limit instead of skipping it" do
    nested = ("[" * 101) + "0" + ("]" * 101)
    error = assert_raises(Queues::InvalidDelivery) { Queues::Message.decode(nested) }
    assert_includes error.message, "nesting limit"
  end

  it "does not expose an invalid scheduled_at value" do
    error = assert_raises(Queues::InvalidDelivery) { decode("scheduled_at" => "private date") }
    assert_includes error.message, "scheduled_at"
    refute_includes error.full_message, "private date"
  end

  it "requires an Active Job class and an exact allowlist match" do
    previous = Queues.allowed_job_classes
    assert_raises(Queues::InvalidDelivery) { decode("job_class" => "Kernel").resolve_job_class }
    inherited = decode("job_class" => "#{ExportJobV2}::SendJob")
    assert_raises(Queues::Message::MissingJobClass) { inherited.resolve_job_class }
    Queues.configure { |config| config.allowed_job_classes = ExportJobV2.name }

    assert_same ExportJobV2, decode("job_class" => ExportJobV2.name).resolve_job_class
    assert_raises(Queues::InvalidDelivery) { decode({}).resolve_job_class }
  ensure
    Queues.allowed_job_classes = previous
  end

  private

  def decode(fields, envelope = {})
    data = ExportJob.new.serialize.merge(fields)
    Queues::Message.decode(JSON.generate(envelope.merge("data" => data)))
  end
end
