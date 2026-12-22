# frozen_string_literal: true

require_relative "boot"
require "rails"
require "active_job/railtie"
Bundler.require

class QueueApp < Rails::Application
  config.root = File.expand_path("..", __dir__)
  config.eager_load = true
  config.rake_eager_load = true
  config.enable_reloading = true
  config.active_job.queue_adapter = :managed_queues
  config.managed_queues.allowed_job_classes = %w[ReportJob]
end
