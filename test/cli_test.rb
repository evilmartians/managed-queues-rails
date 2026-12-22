# frozen_string_literal: true

require_relative "support/managed_queues_test_case"
require "laravel_cloud/managed_queues/cli"

class ManagedQueuesCLITest < ManagedQueuesTestCase
  CLI = Queues::CLI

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

  %w[TERM INT].each do |signal|
    it "finishes the running job on #{signal} and restores the handler" do
      original = Signal.trap(signal, "IGNORE")
      ReportJob.perform_later(42)
      agent = start_agent([delivery])
      stop = ->(_) { Signal.trap(signal, "DEFAULT").call }

      ActiveSupport::Notifications.subscribed(stop, "perform_start.active_job") { run_cli }

      assert_equal [42], @runs.map(&:report_id)
      assert_equal %w[GET POST], agent.requests.map(&:first)
      assert_equal [CLOSED], agent.results
      assert_equal "IGNORE", Signal.trap(signal, "DEFAULT")
    ensure
      Signal.trap(signal, original)
    end
  end

  private

  def run_cli
    Dir.mktmpdir do |root|
      Dir.mkdir("#{root}/config")
      File.write("#{root}/config/environment.rb", "")
      Dir.chdir(root) do
        Queues::Worker.stub(:new, worker) { CLI.run(%w[work --max-jobs 2]) }
      end
    end
  end
end
