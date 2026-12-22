# frozen_string_literal: true

module LaravelCloud
  module ManagedQueues
    class Railtie < Rails::Railtie
      config.managed_queues = ManagedQueues

      rake_tasks do
        load File.expand_path("tasks.rake", __dir__)
      end
    end
  end
end
