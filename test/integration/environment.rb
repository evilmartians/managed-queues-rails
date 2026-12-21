# frozen_string_literal: true

require "bundler/setup"
require "rails"
require "active_job/railtie"
Bundler.require
require "aws-sdk-sqs"

class QueueApp < Rails::Application
  config.root = Dir.pwd
  config.eager_load = false
  config.enable_reloading = true
  config.active_job.queue_adapter = :laravel_cloud
end
QueueApp.initialize!

class ErrorLog
  def report(error, handled:, **)
    File.open("errors", "a") { |file| file.puts "#{error.class} handled=#{handled}" }
  end
end
Rails.error.subscribe(ErrorLog.new)

Aws.config[:sqs] = { stub_responses: { send_message: lambda do |request|
  File.open("sends", "a") { |file| file.puts JSON.generate(request.params) }
  { message_id: SecureRandom.uuid }
end } }

# Load the class before the first poll so replacing its file requires a reload.
abort "Wrong adapter" unless ReportJob.queue_adapter.is_a?(ActiveJob::QueueAdapters::LaravelCloudAdapter)
