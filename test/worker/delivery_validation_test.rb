# frozen_string_literal: true

require_relative "../support/managed_queues_test_case"

class ManagedQueuesDeliveryValidationTest < ManagedQueuesTestCase
  it "skips broken JSON and runs the next legacy job" do
    start_log
    ReportJob.perform_later(42)
    broken = delivery.merge("body" => '{"arguments":private-value}')
    legacy = delivery(count: 2) do |data|
      data.delete("executions")
      data.delete("enqueued_at")
      data["exception_executions"] = nil
    end

    assert_equal [CLOSED, CLOSED], deliver(broken, legacy)
    receipts = @agent.requests.filter_map { |_, _, result| result&.fetch("receiptHandle") }
    assert_equal [broken.fetch("receiptHandle"), legacy.fetch("receiptHandle")], receipts
    assert_equal [42], @runs.map(&:report_id)
    assert_equal %w[queued started processed], event_types
    assert_includes @diagnostics.string, "invalid JSON in job body"
    refute_match(/private-value|receipt-/, @diagnostics.string)
  end

  it "leaves invalid envelopes and unsupported schemas unacknowledged" do
    ReportJob.perform_later(42)
    invalid = delivery(count: 99) { |data| data["executions"] = "1" }
    assert_unacknowledged(delivery.except("receiptHandle"), Queues::Agent::InvalidResponse)
    assert_unacknowledged(delivery.merge("attributes" => "invalid"), Queues::Agent::InvalidResponse)
    assert_unacknowledged(invalid, Queues::InvalidDelivery)
    assert_empty @runs
  end

  it "stops without acknowledging a body over the JSON nesting limit" do
    ReportJob.perform_later(42)
    nested = ("[" * 101) + "0" + ("]" * 101)

    error = assert_unacknowledged(delivery.merge("body" => nested), Queues::InvalidDelivery)
    assert_includes error.message, "nesting limit"
    assert_empty @runs
  end

  it "stops on a load error and blocks autoload on denied redelivery" do
    previous = Queues.allowed_job_classes
    self.class.autoload(:UnavailableJob, File.join(__dir__, "private-source.rb"))
    ReportJob.perform_later(42)
    item = delivery { |data| data["job_class"] = "#{self.class}::UnavailableJob" }
    error = assert_unacknowledged(item, Queues::Message::JobClassLoadError)
    assert_nil error.cause
    refute_match(/private-source|receipt-/, error.full_message + @diagnostics.string)

    Queues.allowed_job_classes = []
    redelivery = delivery(count: 2).merge("body" => item.fetch("body"))
    ReportJob.perform_later(43)
    ActiveJob::Base.logger.stub(:warn, ->(*) { raise IOError }) do
      assert_equal [CLOSED, CLOSED], deliver(redelivery, delivery(1), tries: 3)
    end
    assert_empty @runs
    assert_equal 2, sends.size
  ensure
    Queues.allowed_job_classes = previous
    self.class.send(:remove_const, :UnavailableJob) if self.class.const_defined?(:UnavailableJob, false)
  end

  private

  def assert_unacknowledged(item, error)
    agent = start_agent([item])
    raised = assert_raises(error) { worker.run }
    assert_equal %w[GET], agent.requests.map(&:first)
    raised
  end
end
