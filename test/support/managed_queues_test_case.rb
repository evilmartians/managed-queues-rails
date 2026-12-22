# frozen_string_literal: true

require_relative "../test_helper"
require_relative "agent_stub"
require "aws-sdk-sqs"
require "active_support/core_ext/enumerable"
require "stringio"

class ManagedQueuesTestCase < Minitest::Spec
  Queues = ManagedQueues
  PREFIX = "https://sqs.us-east-2.amazonaws.com/000000000000"
  RESULT_EVENT = "agent_result.managed_queues"
  CLOSED = ["processed", nil].freeze

  class ReportJob < ActiveJob::Base
    Run = Data.define(:report_id, :job_id, :executions, :provider_job_id)
    PERFORMED = []

    def perform(report_id)
      PERFORMED << Run.new(report_id:, job_id:, executions:, provider_job_id:)
    end
  end

  class FailingJob < ActiveJob::Base
    def perform(*)
      raise "worker retry"
    end
  end

  before do
    @old_logger = ActiveJob::Base.logger
    @old_adapter = ActiveJob::Base.queue_adapter
    @diagnostics = StringIO.new
    ActiveJob::Base.logger = Logger.new(@diagnostics)
    @runs = ReportJob::PERFORMED.clear
    @env = {}
    @sqs = Aws::SQS::Client.new(region: "us-east-2", stub_responses: {send_message: {message_id: "sent-id"}})
    configure
  end

  after do
    ActiveJob::Base.logger = @old_logger
    ActiveJob::Base.queue_adapter = @old_adapter
    @agent&.close
    @log&.close
    @log_thread.join(2) || raise("Log collector failed to stop") if @log_thread

    FileUtils.remove_entry(@log_dir) if @log_dir
  end

  private

  def configure(queue: "reports", enabled: true, prefix: "#{PREFIX}/", sqs: @sqs)
    @env[Queues::Configuration::ENV_KEY] = JSON.generate(
      connection: {prefix: prefix, suffix: "-lab", queue: queue}, agent: {enabled: enabled}
    )
    @dispatcher = Queues::Dispatcher.new(Queues::Configuration.new(@env), sqs:)
    ActiveJob::Base.queue_adapter = ActiveJob::QueueAdapters::ManagedQueuesAdapter.new(dispatcher: @dispatcher)
  end

  def sends
    @sqs.api_requests.pluck(:params)
  end

  def batch_success(entry, message_id)
    {id: entry.fetch(:id), message_id: message_id, md5_of_message_body: "stub"}
  end

  def successful_batch
    lambda do |context|
      {successful: context.params.fetch(:entries).map { |entry| batch_success(entry, "sent") }, failed: []}
    end
  end

  def payload(index = 0)
    JSON.parse(sends.fetch(index).fetch(:message_body))
  end

  def delivery(index = 0, count: 1, retries: nil)
    request = sends.fetch(index)
    body = request.fetch(:message_body)
    if retries || block_given?
      envelope = JSON.parse(body)
      envelope["worker_retries"] = retries if retries
      yield envelope.fetch("data") if block_given?
      body = JSON.generate(envelope)
    end

    {"messageId" => "m#{index}", "receiptHandle" => "receipt-#{index}-#{count}",
     "queueUrl" => request.fetch(:queue_url), "body" => body,
     "attributes" => {"ApproximateReceiveCount" => count.to_s}}
  end

  def start_agent(...)
    @agent&.close
    @agent = TestSockets::AgentStub.new(...)
    @env["LARAVEL_CLOUD_AGENT_SOCKET"] = @agent.path
    @agent
  end

  def worker
    Queues::Worker.new(config: Queues::Configuration.new(@env), dispatcher: @dispatcher)
  end

  def deliver(*messages, **options)
    agent = start_agent(messages)
    worker.run(max_jobs: messages.size, **options)
    agent.results
  end

  # Use deliver for failed sends. The SDK records rejected requests too.
  def run_jobs(limit = 1, **options)
    index = -1
    agent = start_agent do
      index += 1
      delivery(index) if sends[index]
    end
    worker.run(max_jobs: limit, **options)
    agent.results
  end

  def start_log
    @log_dir = Dir.mktmpdir("mq-", "/tmp")
    @log = UNIXServer.new(File.join(@log_dir, "events"))
    @log_entries = []
    @log_thread = Thread.new do
      loop do
        socket = @log.accept
        data = socket.read
        if data == "\n"
          socket.write("ok")
        else
          @log_entries << data
        end
      ensure
        socket&.close
      end
    rescue IOError, Errno::EBADF
      raise unless @log.closed?
    end
    @env["LARAVEL_CLOUD_LOG_SOCKET"] = @log.path
    configure
  end

  def agent_results(&block)
    results = []
    listener = lambda do |event|
      results << event.payload
      if @log && event.payload.fetch(:outcome) == :accepted
        UNIXSocket.open(@log.path) { |socket| socket.puts('{"type":"ack"}') }
      end
    end
    ActiveSupport::Notifications.subscribed(listener, RESULT_EVENT, &block)
    results
  end

  def events
    # A barrier ensures the collector has read all earlier connections.
    UNIXSocket.open(@log.path) do |socket|
      socket.timeout = 2
      socket.write("\n")
      socket.close_write
      raise "Log collector did not acknowledge barrier" unless socket.read == "ok"
    end
    @log_entries.map { |entry| JSON.parse(entry) }
  end

  def event_types(log = events)
    log.map { |event| event["type"] || event.fetch("_cloud_event") }
  end

  def failure(log = events)
    log.select { |event| event["_cloud_event"] == "failed_job" }.sole
  end
end
