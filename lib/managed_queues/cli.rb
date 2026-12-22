# frozen_string_literal: true

require "optparse"
require_relative "../managed_queues"

module LaravelCloud
  module ManagedQueues
    module CLI
      STOP_SIGNALS = %w[TERM INT].freeze

      def self.run(arguments, out: $stdout, err: $stderr)
        options = {}
        parser = OptionParser.new(
          "Usage: activejob-laravel-cloud work [--max-jobs N] [--max-time SECONDS] " \
          "[--queue=NAME] [--tries N] [--backoff SECONDS]"
        ) { |worker_parser| add_worker_options(worker_parser, options) }
        parser.on("-h", "--help", "Show usage") do
          out.puts(parser)
          return 0
        end
        parser.on("--version", "Show the version") do
          out.puts(VERSION)
          return 0
        end

        args = parser.parse(arguments)
        if args != ["work"]
          err.puts(parser.banner)
          return 1
        end

        work(**options)
        0
      rescue OptionParser::ParseError, Error => error
        err.puts(error.message)
        1
      end

      def self.add_worker_options(parser, options)
        parser.on(
          "--max-jobs N", OptionParser::DecimalInteger,
          "Exit after N acknowledged deliveries, including failures and replacements"
        ) do |count|
          raise OptionParser::InvalidArgument, "must be positive" if count < 1

          options[:max_jobs] = count
        end
        parser.on(
          "--max-time SECONDS", OptionParser::DecimalInteger, "Stop starting new polls after SECONDS"
        ) do |seconds|
          raise OptionParser::InvalidArgument, "must be positive" if seconds < 1

          options[:max_time] = seconds
        end
        # Let OptionParser leave a following switch such as -h alone, then require the name here.
        parser.on(
          "--queue [NAME]", String, "Optional. NAME is required if used. The Agent selects the queue."
        ) do |name|
          raise OptionParser::MissingArgument if name.nil? || name.strip.empty? || name.start_with?("--")
        end
        parser.on(
          "--tries N", OptionParser::DecimalInteger,
          "Worker attempt budget, including the initial attempt (default: 1)"
        ) do |count|
          raise OptionParser::InvalidArgument, "must be at least 1" if count < 1

          options[:tries] = count
        end
        parser.on(
          "--backoff SECONDS", OptionParser::DecimalInteger,
          "Worker retry delay in seconds (0–#{MAX_DELAY_SECONDS}, default: 0)"
        ) do |seconds|
          valid_delay = (0..MAX_DELAY_SECONDS).cover?(seconds)
          raise OptionParser::InvalidArgument, "must be between 0 and #{MAX_DELAY_SECONDS}" unless valid_delay

          options[:backoff] = seconds
        end
      end
      private_class_method :add_worker_options

      def self.work(**options)
        environment = File.expand_path("config/environment.rb")
        unless File.file?(environment)
          raise ConfigurationError, "Run work from a Rails application with config/environment.rb"
        end

        # Register the adapter and retry_on tracking before the app loads job classes.
        require "activejob-laravel-cloud"
        require environment
        start(**options)
      end
      private_class_method :work

      def self.start(**options)
        worker = Worker.new
        previous_handlers = {}
        STOP_SIGNALS.each { |signal| previous_handlers[signal] = Signal.trap(signal) { worker.stop } }
        worker.run(**options)
      ensure
        previous_handlers&.each { |signal, handler| Signal.trap(signal, handler) }
      end
    end
  end
end
