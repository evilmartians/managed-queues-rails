# frozen_string_literal: true

require_relative "support/managed_queues_test_case"
require "laravel_cloud/managed_queues/cli"

class ManagedQueuesCLITest < ManagedQueuesTestCase
  CLI = Queues::CLI

  it "accepts a separate queue name and parses worker options as decimal" do
    options = []
    CLI.stub(:work, ->(**args) { options << args }) do
      assert_equal 0, CLI.run(%w[work --queue reports --max-jobs 010 --max-time 08 --tries 010 --backoff 08])
    end
    assert_equal [{ max_jobs: 10, max_time: 8, tries: 10, backoff: 8 }], options
  end

  it "names the invalid option before booting Rails" do
    [%w[--tries 0x10], %w[--queue], %w[--queue -h]].each do |flags|
      error = StringIO.new
      assert_equal 1, CLI.run(["work", *flags], err: error)
      assert_includes error.string, flags.first
    end
  end
end
