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

  it "reports UTC timestamps with microsecond precision" do
    collector = Collector.new(:ok)
    time = Time.iso8601("2026-01-01T00:00:00.123456+02:00")
    Addrinfo.stub(:unix, collector) { Queues::Events.new("/unused.sock").emit("started", "reports", at: time) }
    assert_equal "2025-12-31 22:00:00.123456", JSON.parse(collector.string).fetch("timestamp")
  end

  it "does not repeat an ambiguous write" do
    collector = Collector.new(:write)
    Addrinfo.stub(:unix, collector) { report_failure }
    assert_equal 1, collector.attempts
    assert_includes @diagnostics.string, "could not send failed_job event (IOError)"
  end

  private

  def report_failure
    error = StandardError.new("café".encode(Encoding::ISO_8859_1))
    message = Queues::Message.decode(JSON.generate("data" => ReportJob.new(42).serialize))
    execution = Queues::Execution.rejected(message, error)
    Queues::Events.new("/unused.sock").failed_job("reports", message, execution, id: "id", message_id: "m")
  end
end
