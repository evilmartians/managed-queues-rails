# frozen_string_literal: true

require_relative "lib/managed_queues/version"

Gem::Specification.new do |spec|
  spec.name = "managed_queues"
  spec.version = ManagedQueues::VERSION
  spec.authors = ["Igor Platonov", "Vladimir Dementyev"]
  spec.license = "MIT"
  spec.summary = "Run Rails Active Job jobs with Laravel Cloud Managed Queues"
  spec.homepage = "https://github.com/evilmartians/managed-queues-rails"
  spec.metadata = {
    "source_code_uri" => spec.homepage,
    "bug_tracker_uri" => "#{spec.homepage}/issues"
  }

  spec.required_ruby_version = ">= 3.3"

  spec.files = Dir["lib/**/*.{rb,rake}", "exe/managed-queues", "README.md", "LICENSE"]
  spec.bindir = "exe"
  spec.executables = ["managed-queues"]

  spec.add_dependency "activejob", ">= 7.1", "< 9"
  spec.add_dependency "aws-sdk-sqs", "~> 1.133"
  spec.add_dependency "zeitwerk", ">= 2.6.13", "< 3"
end
