# frozen_string_literal: true

require "json"
require "uri"

module LaravelCloud
  module ManagedQueues
    class Configuration
      ENV_KEY = "LARAVEL_CLOUD_MANAGED_QUEUES_CONFIG"

      attr_reader :default_queue, :agent_socket, :log_socket

      def self.fifo?(queue)
        queue.end_with?(".fifo")
      end

      def initialize(env = ENV)
        config = JSON.parse(env.fetch(ENV_KEY, "{}"))
        raise ConfigurationError, "#{ENV_KEY} must contain a JSON object" unless config.is_a?(Hash)

        connection = section(config, "connection")
        agent = section(config, "agent")

        @prefix = parse_sqs_prefix(connection["prefix"])
        @suffix = connection["suffix"].to_s
        @default_queue = default_queue_name(connection, config)
        @region = nonempty_string(connection["region"]) || "us-east-1"
        @ecs_credentials = connection["credentials"] == "ecs"
        @agent_enabled = agent["enabled"] == true
        @agent_socket = agent_socket_path(agent, env)
        @log_socket = log_socket_path(env)
      rescue JSON::ParserError
        raise ConfigurationError, "#{ENV_KEY} contains invalid JSON", cause: nil
      end

      def sqs_options
        options = {region: @region}
        options[:credentials] = Aws::ECSCredentials.new if @ecs_credentials
        options
      end

      def queue_url(queue)
        validate_sqs_prefix!

        return "#{@prefix}/#{queue.delete_suffix(".fifo")}#{@suffix}.fifo" if self.class.fifo?(queue)

        "#{@prefix}/#{queue}#{@suffix}"
      end

      def validate_sqs_prefix!
        return if @prefix

        raise ConfigurationError, "#{ENV_KEY} must provide an HTTP or HTTPS SQS connection prefix", cause: nil
      end

      def queue_name(queue_url)
        name = queue_url.rpartition("/").last
        return "#{name.delete_suffix(".fifo").delete_suffix(@suffix)}.fifo" if self.class.fifo?(name)

        name.delete_suffix(@suffix)
      end

      def agent_enabled?
        @agent_enabled
      end

      private

      def parse_sqs_prefix(value)
        return unless value.is_a?(String)

        prefix = value.sub(%r{/+\z}, "")
        uri = URI.parse(prefix)
        prefix if uri.is_a?(URI::HTTP) && !uri.host.to_s.empty?
      rescue URI::InvalidURIError
        nil
      end

      def default_queue_name(connection, config)
        nonempty_string(connection["queue"]) || nonempty_string(config["queue"]) || "default"
      end

      def agent_socket_path(agent, env)
        nonempty_string(agent["socket"]) ||
          nonempty_string(env["LARAVEL_CLOUD_AGENT_SOCKET"]) ||
          "/tmp/cloud-agent.sock"
      end

      def log_socket_path(env)
        # One-off Cloud commands can have the Dashboard socket without the override.
        address = env.fetch("LARAVEL_CLOUD_LOG_SOCKET") do
          "/tmp/cloud-init.sock" if nonempty_string(env["LARAVEL_CLOUD_ENV_UUID"])
        end
        nonempty_string(address&.delete_prefix("unix://"))
      end

      def section(config, key)
        value = config[key]
        value.is_a?(Hash) ? value : {}
      end

      def nonempty_string(value)
        value if value.is_a?(String) && !value.empty?
      end
    end
  end
end
