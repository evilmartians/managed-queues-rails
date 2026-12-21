# frozen_string_literal: true

require "rake/testtask"

Rake::TestTask.new(:test) do |task|
  files = FileList["test/**/*_test.rb"]
  files.exclude("test/integration/**/*") unless Gem.loaded_specs.key?("railties")
  task.test_files = files
end

task default: :test
