# frozen_string_literal: true

require_relative "lib/laravel_cloud/managed_queues/version"

Gem::Specification.new do |spec|
  spec.name = "activejob-laravel-cloud"
  spec.version = LaravelCloud::ManagedQueues::VERSION
  spec.authors = ["Igor Platonov"]
  spec.license = "MIT"
  spec.summary = "Run Rails Active Job jobs with Laravel Cloud Managed Queues"
  spec.homepage = "https://laravel.com/cloud/managed-queues"

  spec.required_ruby_version = ">= 3.3"

  spec.files = Dir["lib/**/*.{rb,rake}", "exe/activejob-laravel-cloud", "README.md", "LICENSE"]
  spec.bindir = "exe"
  spec.executables = ["activejob-laravel-cloud"]

  spec.add_dependency "activejob", ">= 7.1", "< 9"
  spec.add_dependency "aws-sdk-sqs", "~> 1.133"
  spec.add_dependency "zeitwerk", ">= 2.6.13", "< 3"
end
