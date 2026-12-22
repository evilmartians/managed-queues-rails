# frozen_string_literal: true

require_relative "application"
require "aws-sdk-sqs"

QueueApp.initialize!
abort "Managed Queues was not eager loaded" if LaravelCloud::ManagedQueues.autoload?(:BatchSender)
File.open("boots", "a") { |file| file.puts "environment" }

class ErrorLog
  def report(error, handled:, **)
    File.open("errors", "a") { |file| file.puts "#{error.class} handled=#{handled}" }
  end
end
Rails.error.subscribe(ErrorLog.new)

Aws.config[:sqs] = {stub_responses: {send_message: lambda do |request|
  File.open("sends", "a") { |file| file.puts JSON.generate(request.params) }
  {message_id: SecureRandom.uuid}
end}}

# Load the class before the first poll so replacing its file requires a reload.
abort "Wrong adapter" unless ReportJob.queue_adapter.is_a?(ActiveJob::QueueAdapters::LaravelCloudAdapter)
abort "Wrong allowlist" unless LaravelCloud::ManagedQueues.allowed_job_classes == %w[ReportJob]
