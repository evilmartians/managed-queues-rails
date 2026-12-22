# frozen_string_literal: true

require_relative "test_helper"
require "aws-sdk-sqs"

class ManagedQueuesConfigurationTest < Minitest::Spec
  Configuration = LaravelCloud::ManagedQueues::Configuration

  it "hides credentials in a JSON parse error" do
    error = assert_raises(LaravelCloud::ManagedQueues::ConfigurationError) do
      Configuration.new(Configuration::ENV_KEY => '{"credentials":"private payload"')
    end
    refute_includes error.full_message, "private payload"
    assert_nil error.cause
  end

  it "requires a JSON object for configuration" do
    assert_raises(LaravelCloud::ManagedQueues::ConfigurationError) do
      Configuration.new(Configuration::ENV_KEY => '["private payload"]')
    end
  end

  it "prefers the connection and agent sections" do
    connection = {
      queue: "inner", prefix: "http://queue.invalid:9324/path///", suffix: "-lab",
      region: "eu-west-3", credentials: "ecs"
    }
    settings = {queue: "outer", connection: connection, agent: {socket: "/agent-config"}}
    config = Configuration.new(Configuration::ENV_KEY => JSON.generate(settings),
                               "LARAVEL_CLOUD_AGENT_SOCKET" => "/agent-env")

    credentials = Object.new
    options = Aws::ECSCredentials.stub(:new, credentials) { config.sqs_options }
    assert_equal({region: "eu-west-3", credentials: credentials}, options)
    assert_equal "http://queue.invalid:9324/path/inner-lab", config.queue_url(config.default_queue)
    assert_equal "http://queue.invalid:9324/path/inner-lab.fifo", config.queue_url("inner.fifo")
    assert_equal "/agent-config", config.agent_socket
  end

  it "uses the Dashboard socket only when configured or in a Cloud environment" do
    assert_nil Configuration.new({}).log_socket
    cloud = {"LARAVEL_CLOUD_ENV_UUID" => "env-test"}
    assert_equal "/tmp/cloud-init.sock", Configuration.new(cloud).log_socket
    explicit = cloud.merge("LARAVEL_CLOUD_LOG_SOCKET" => "unix:///log.sock")
    assert_equal "/log.sock", Configuration.new(explicit).log_socket
    assert_nil Configuration.new(cloud.merge("LARAVEL_CLOUD_LOG_SOCKET" => "")).log_socket
  end
end
