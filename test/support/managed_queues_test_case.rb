# frozen_string_literal: true

require_relative "../test_helper"
require_relative "sockets"
require "aws-sdk-sqs"
require "active_support/core_ext/enumerable"
require "stringio"

class ManagedQueuesTestCase < Minitest::Spec
  Queues = LaravelCloud::ManagedQueues
  PREFIX = "https://sqs.us-east-2.amazonaws.com/000000000000"
  RESULT_EVENT = "agent_result.laravel_cloud"
  CLOSED = ["processed", nil].freeze

  class ReportJob < ActiveJob::Base
    Run = Data.define(:report_id, :job_id, :executions, :provider_job_id)
    PERFORMED = []

    def perform(report_id)
      PERFORMED << Run.new(report_id:, job_id:, executions:, provider_job_id:)
    end
  end

  before do
    @old_logger = ActiveJob::Base.logger
    @old_adapter = ActiveJob::Base.queue_adapter
    @diagnostics = StringIO.new
    ActiveJob::Base.logger = Logger.new(@diagnostics)
    @runs = ReportJob::PERFORMED.clear
    @env = {}
    @sqs = Aws::SQS::Client.new(region: "us-east-2", stub_responses: { send_message: { message_id: "sent-id" } })
    configure
  end

  after do
    ActiveJob::Base.logger = @old_logger
    ActiveJob::Base.queue_adapter = @old_adapter
    @agent&.close
  end

  private

  def configure(queue: "reports", enabled: true, prefix: "#{PREFIX}/", sqs: @sqs)
    @env[Queues::Configuration::ENV_KEY] = JSON.generate(
      connection: { prefix: prefix, suffix: "-lab", queue: queue }, agent: { enabled: enabled }
    )
    @dispatcher = Queues::Dispatcher.new(Queues::Configuration.new(@env), sqs:)
    ActiveJob::Base.queue_adapter = ActiveJob::QueueAdapters::LaravelCloudAdapter.new(dispatcher: @dispatcher)
  end

  def sends
    @sqs.api_requests.pluck(:params)
  end

  def payload(index = 0)
    JSON.parse(sends.fetch(index).fetch(:message_body))
  end

  def delivery(index = 0, count: 1)
    body = payload(index)
    yield body.fetch("data") if block_given?
    { "messageId" => "m#{index}", "receiptHandle" => "receipt-#{index}-#{count}",
      "queueUrl" => sends.fetch(index).fetch(:queue_url), "body" => JSON.generate(body),
      "attributes" => { "ApproximateReceiveCount" => count.to_s } }
  end

  def start_agent(...)
    @agent&.close
    @agent = TestSockets::AgentStub.new(...)
    @env["LARAVEL_CLOUD_AGENT_SOCKET"] = @agent.path
    @agent
  end

  def worker
    Queues::Worker.new(config: Queues::Configuration.new(@env))
  end

  def deliver(*messages, **options)
    agent = start_agent(messages)
    worker.run(max_jobs: messages.size, **options)
    agent.results
  end

  def run_jobs(limit = 1, **options)
    index = -1
    agent = start_agent do
      index += 1
      delivery(index) if sends[index]
    end
    worker.run(max_jobs: limit, **options)
    agent.results
  end

  def agent_results(&block)
    results = []
    listener = ->(event) { results << event.payload }
    ActiveSupport::Notifications.subscribed(listener, RESULT_EVENT, &block)
    results
  end
end
