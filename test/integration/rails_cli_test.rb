# frozen_string_literal: true

require "bundler/setup"
require "minitest/autorun"
require "open3"
require_relative "../support/agent_stub"

class RailsCLITest < Minitest::Test
  SOURCE = Gem.loaded_specs.fetch("activejob-laravel-cloud").full_gem_path
  CLI = File.join(SOURCE, "exe", "activejob-laravel-cloud")

  def setup
    @root = Dir.mktmpdir("mq-cli-")
    FileUtils.mkdir_p(["#{@root}/config", "#{@root}/app/jobs", "#{@root}/bin"])
    FileUtils.cp(["#{__dir__}/application.rb", "#{__dir__}/environment.rb"], "#{@root}/config")
    FileUtils.cp("#{__dir__}/report_job.rb", "#{@root}/app/jobs")
    File.write("#{@root}/config/boot.rb", "require 'bundler/setup'\n")
    File.write("#{@root}/bin/rails", <<~RUBY)
      APP_PATH = File.expand_path("../config/application", __dir__)
      require_relative "../config/boot"
      require "rails/commands"
    RUBY
    File.write("#{@root}/Rakefile", <<~RUBY)
      require_relative "config/application"
      Rails.application.load_tasks
    RUBY
    File.write("#{@root}/errors", "")
  end

  def teardown
    FileUtils.remove_entry(@root) if @root
  end

  def test_rails_reports_only_the_unhandled_exception
    output, status = run_worker("success", "discard", "fail")
    assert_predicate status, :success?, output
    assert_equal %w[success discard fail], File.readlines("#{@root}/runs", chomp: true)
    assert_equal ["ArgumentError handled=false"], File.readlines("#{@root}/errors", chomp: true)
    assert_equal %w[GET POST GET POST GET POST], @agent.requests.map(&:first)
    sends = File.readlines("#{@root}/sends")
    assert_equal 4, sends.size
    retry_request = JSON.parse(sends.last)
    assert_equal 7, retry_request.fetch("delay_seconds")
    assert_equal ["fail"], JSON.parse(retry_request.fetch("message_body")).dig("data", "arguments")
  end

  def test_checks_the_reloaded_adapter_before_acknowledging
    output, status = run_worker("success", command: %w[bin/rails managed_queues:start]) do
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

  def test_installs_and_runs_bin_jobs_without_replacing_an_existing_script
    output, status = run_ruby("bin/rails", "managed_queues:install", env: {})
    assert_predicate status, :success?, output
    script = "#{@root}/bin/jobs"
    assert File.executable?(script)

    output, status = run_worker("change_directory", command: [script, "--max-jobs", "1"], chdir: File.dirname(@root))
    assert_predicate status, :success?, output
    assert_equal ["change_directory"], File.readlines("#{@root}/runs", chomp: true)
    assert_equal File.realpath("#{@root}/app"), File.read("#{@root}/changed-directory")
    assert_equal %w[GET POST], @agent.requests.map(&:first)
    assert_equal %w[environment environment], File.readlines("#{@root}/boots", chomp: true)

    File.write(script, "# Existing worker\n")
    output, status = run_ruby("bin/rails", "managed_queues:install", env: {})
    assert_predicate status, :success?, output
    assert_equal "# Existing worker\n", File.read(script)
  end

  private

  def run_ruby(*args, env:, chdir: @root)
    env = env.merge("BUNDLE_GEMFILE" => Bundler.default_gemfile.to_s)
    Open3.capture2e(env, "bundle", "exec", Gem.ruby, "-I#{SOURCE}/lib", *args, chdir:)
  end

  def run_worker(*actions, command: nil, chdir: @root)
    deliveries = []
    @agent = TestSockets::AgentStub.new do
      yield if block_given?
      deliveries.shift
    end
    config = {agent: {enabled: true, socket: @agent.path}, connection: {prefix: "https://queue.invalid/123"}}
    env = {"LARAVEL_CLOUD_MANAGED_QUEUES_CONFIG" => JSON.generate(config)}
    script = 'ARGV.each { |action| abort "Enqueue failed" unless ReportJob.perform_later(action) }'
    output, status = run_ruby("-r./config/environment", "-e", script, *actions, env:)
    assert_predicate status, :success?, output
    File.foreach("#{@root}/sends").with_index do |line, index|
      params = JSON.parse(line)
      deliveries << {"queueUrl" => params.fetch("queue_url"), "body" => params.fetch("message_body"),
                     "messageId" => "m#{index}", "receiptHandle" => "r#{index}"}
    end
    command ||= [
      CLI, "work", "--queue=reports", "--tries", "2", "--backoff", "7",
      "--max-jobs", actions.size.to_s, "--max-time", "60"
    ]
    run_ruby(*command, env:, chdir:)
  ensure
    @agent&.close
  end
end
