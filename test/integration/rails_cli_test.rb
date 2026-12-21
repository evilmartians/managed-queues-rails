# frozen_string_literal: true

require "bundler/setup"
require "minitest/autorun"
require "open3"
require_relative "../support/agent_stub"

class RailsCLITest < Minitest::Test
  SOURCE = File.expand_path("../..", __dir__)
  CLI = File.join(SOURCE, "exe", "activejob-laravel-cloud")

  def teardown
    FileUtils.remove_entry(@root) if @root
  end

  def test_rails_reports_only_the_unhandled_exception
    output, status = run_worker("success", "discard", "fail")
    assert_predicate status, :success?, output
    assert_equal %w[success discard fail], File.readlines("#{@root}/runs", chomp: true)
    assert_equal ["ArgumentError handled=false"], File.readlines("#{@root}/errors", chomp: true)
    assert_equal %w[GET POST GET POST GET POST], @agent.requests.map(&:first)
    sends = File.readlines("#{@root}/sends").map { |line| JSON.parse(line) }
    assert_equal 4, sends.size
    assert_equal 7, sends.last.fetch("delay_seconds")
    assert_equal ["fail"], JSON.parse(sends.last.fetch("message_body")).dig("data", "arguments")
  end

  def test_checks_the_reloaded_adapter_before_acknowledging
    output, status = run_worker("success") do
      # An added file triggers the watcher even on filesystems with coarse timestamps.
      File.write("#{@root}/app/jobs/reload_marker.rb", "class ReloadMarker; end")
      File.write(
        "#{@root}/app/jobs/report_job.rb", "class ReportJob < ActiveJob::Base\n  self.queue_adapter = :async\nend"
      )
    end
    refute_predicate status, :success?
    assert_includes output, "Job class ReportJob must use the laravel_cloud queue adapter"
    assert_equal ["GET"], @agent.requests.map(&:first)
    refute_path_exists "#{@root}/runs"
  end

  private

  def prepare_app
    @root = Dir.mktmpdir("mq-cli-")
    FileUtils.mkdir_p(["#{@root}/config", "#{@root}/app/jobs"])
    FileUtils.cp("#{__dir__}/environment.rb", "#{@root}/config")
    FileUtils.cp("#{__dir__}/report_job.rb", "#{@root}/app/jobs")
    File.write("#{@root}/errors", "")
  end

  def run_ruby(*args, env:)
    env = env.merge("BUNDLE_GEMFILE" => File.join(__dir__, "Gemfile"))
    Open3.capture2e(env, "bundle", "exec", Gem.ruby, "-I#{SOURCE}/lib", *args, chdir: @root)
  end

  def run_worker(*actions)
    prepare_app
    deliveries = []
    @agent = TestSockets::AgentStub.new do
      yield if block_given?
      deliveries.shift
    end
    config = { agent: { enabled: true, socket: @agent.path }, connection: { prefix: "https://queue.invalid/123" } }
    env = { "LARAVEL_CLOUD_MANAGED_QUEUES_CONFIG" => JSON.generate(config) }
    script = 'ARGV.each { |action| abort "Enqueue failed" unless ReportJob.perform_later(action) }'
    output, status = run_ruby("-r./config/environment", "-e", script, *actions, env:)
    assert_predicate status, :success?, output
    File.foreach("#{@root}/sends").with_index do |line, index|
      params = JSON.parse(line)
      deliveries << { "queueUrl" => params.fetch("queue_url"), "body" => params.fetch("message_body"),
                      "messageId" => "m#{index}", "receiptHandle" => "r#{index}" }
    end
    run_ruby(CLI, "work", "--queue=reports", "--tries", "2", "--backoff", "7",
             "--max-jobs", actions.size.to_s, "--max-time", "60", env:)
  ensure
    @agent&.close
  end
end
