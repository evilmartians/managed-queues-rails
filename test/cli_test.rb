# frozen_string_literal: true

require_relative "test_helper"

class ManagedQueuesCLITest < Minitest::Spec
  CLI = ManagedQueues::CLI

  it "accepts a separate queue name and parses worker options as decimal" do
    options = []
    CLI.stub(:work, ->(**args) { options << args }) do
      assert_equal 0, CLI.run(%w[work --queue reports --max-jobs 010 --max-time 08 --tries 010 --backoff 08])
    end
    assert_equal [{max_jobs: 10, max_time: 8, tries: 10, backoff: 8}], options
  end

  it "names the invalid option before booting Rails" do
    invalid = [
      %w[--tries 0], %w[--tries 0x10], %w[--backoff -1], %w[--backoff 901],
      %w[--max-jobs 0], %w[--max-time 0], %w[--queue], %w[--queue -h]
    ]
    invalid.each do |flags|
      error = StringIO.new
      assert_equal 1, CLI.run(["work", *flags], err: error)
      assert_includes error.string, flags.first
    end
  end

  it "forwards TERM and INT to the worker and restores the previous handlers" do
    assert_stop_signal("TERM")
    assert_stop_signal("INT")
  end

  private

  def assert_stop_signal(signal)
    original = Signal.trap(signal, "IGNORE")
    worker = ManagedQueues::Worker.new(config: ManagedQueues::Configuration.new({}))
    interrupt = -> { Signal.trap(signal, "DEFAULT").call }
    ManagedQueues::Worker.stub(:new, worker) { worker.stub(:run, interrupt) { CLI.start } }

    assert_predicate worker, :stopping?, signal
    assert_equal "IGNORE", Signal.trap(signal, "DEFAULT")
  ensure
    Signal.trap(signal, original)
  end
end
