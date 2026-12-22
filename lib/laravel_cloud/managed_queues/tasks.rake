# frozen_string_literal: true

require "fileutils"

namespace :managed_queues do
  desc "Start the Laravel Cloud Managed Queues worker"
  task start: :environment do
    require "laravel_cloud/managed_queues/cli"
    LaravelCloud::ManagedQueues::CLI.start
  end

  desc "Install bin/jobs for Laravel Cloud Managed Queues"
  task :install do
    path = Rails.root.join("bin/jobs")
    FileUtils.mkdir_p(path.dirname)
    File.open(path, File::WRONLY | File::CREAT | File::EXCL, 0o755) do |file|
      file.write(<<~RUBY)
        #!/usr/bin/env ruby
        # frozen_string_literal: true

        # Jobs on other threads must be able to change directories.
        Dir.chdir(File.expand_path("..", __dir__))
        require_relative "../config/boot"
        require "laravel_cloud/managed_queues/cli"

        exit LaravelCloud::ManagedQueues::CLI.run(["work", *ARGV])
      RUBY
    end
    puts "Created bin/jobs"
  rescue Errno::EEXIST
    puts "Kept existing bin/jobs. Run bundle exec activejob-laravel-cloud work to start this worker."
  end
end
