# frozen_string_literal: true

require_relative "support/managed_queues_test_case"

class ManagedQueuesEventsTest < ManagedQueuesTestCase
  class Collector < StringIO
    attr_writer :timeout
    attr_reader :attempts

    def initialize(fail_on)
      super()
      @fail_on = fail_on
      @attempts = 0
    end

    def connect(**)
      @attempts += 1
      raise Errno::ECONNREFUSED if @attempts == 1 && @fail_on == :connect

      close if @fail_on == :write
      yield self
    end
  end

  it "reconnects before writing a Failed Job and sends one UTF-8 preview" do
    collector = Collector.new(:connect)
    Addrinfo.stub(:unix, collector) { report_failure }
    assert_equal 2, collector.attempts
    assert_equal "StandardError: café", JSON.parse(collector.string).fetch("exception_preview")
  end

  it "uses only the error class when the message is nil" do
    error = StandardError.new
    def error.message = nil

    collector = Collector.new(:ok)
    Addrinfo.stub(:unix, collector) { report_failure(error) }
    assert_equal "StandardError", JSON.parse(collector.string).fetch("exception_preview")
  end

  it "does not repeat an ambiguous write" do
    collector = Collector.new(:write)
    Addrinfo.stub(:unix, collector) { report_failure }
    assert_equal 1, collector.attempts
    assert_includes @diagnostics.string, "could not send failed_job event (IOError)"
  end

  it "collects large events completely and preserves earlier events across reads" do
    start_log
    queue = "q" * 1_000_000
    publisher = Queues::Events.new(@log.path)
    publisher.emit("queued", queue)
    assert_equal queue, events.sole.fetch("queue")

    publisher.emit("started", "reports")
    assert_equal %w[queued started], event_types
  end

  private

  def report_failure(error = StandardError.new("café".encode(Encoding::ISO_8859_1)))
    message = Queues::Message.decode(JSON.generate("data" => ReportJob.new(42).serialize))
    execution = Queues::Execution.rejected(message, error)
    Queues::Events.new("/unused.sock").failed_job("reports", message, execution, id: "id", message_id: "m")
  end
end
