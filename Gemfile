# frozen_string_literal: true

source "https://rubygems.org"

gemspec
active_job_version = ENV["ACTIVE_JOB_VERSION"]
gem "activejob", active_job_version unless active_job_version.to_s.empty?
gem "minitest", "~> 5.27"
gem "rake", "~> 13.0"
