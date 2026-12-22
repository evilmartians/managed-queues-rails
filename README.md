# Managed Queues for Active Job

Run Rails background jobs on [Laravel Cloud Managed Queues](https://laravel.com/cloud/docs/queues).
Requires Ruby 3.3+ and Active Job 7.1 through 8.x.

## Installation

Copy the source to `gems/managed_queues` in your app.

```ruby
# Gemfile
gem "managed_queues", path: "gems/managed_queues"
```

Run `bundle install`. Deploy the gem with your app.

## Setup

Choose a Standard queue as your Cloud default. Give the app and worker
permission to send SQS messages. Confirm that Cloud can run the worker
command below with access to the Cloud Agent.

```ruby
# config/environments/production.rb
config.active_job.queue_adapter = :managed_queues
```

Try a simple job.

```ruby
# app/jobs/generate_report_job.rb
class GenerateReportJob < ApplicationJob
  def perform(report_id)
    Rails.logger.info("Generating report #{report_id}")
  end
end
```

Run these commands from the app root in production. Enqueue first because
the worker exits on an empty poll.

```sh
bin/rails runner 'abort "Enqueue failed" unless GenerateReportJob.perform_later(42)'
bundle exec managed-queues work
```

Look for `Generating report 42` in the worker log.

## Dispatching jobs

Active Job's default queue maps to your Cloud default. Use `queue_as` or
`set(queue: ...)` for named queues. Standard jobs can be scheduled up to
15 minutes ahead.

```ruby
GenerateReportJob.set(queue: :reports, wait: 5.minutes).perform_later(43)

jobs = [GenerateReportJob.new(44), GenerateReportJob.new(45)]
ActiveJob.perform_all_later(jobs)
```

Rails can split `perform_all_later` by transaction settings. Within each
adapter call, an incomplete FIFO batch stops later batches for that queue.

Check each job's `successfully_enqueued?` and `enqueue_error` for partial
success. After a lost response, resubmitting jobs may create duplicates.

### FIFO queues

FIFO queues run jobs in order within each group. Groups can run in parallel.

```ruby
class ProcessOrderJob < ApplicationJob
  fifo_settings queue: :orders,
                group: -> { "account-#{arguments.first}" },
                dedup_by: -> { "account-#{arguments.first}-order-#{arguments.last}" }

  def perform(account_id, order_id)
    OrderProcessor.call(account_id, order_id)
  end
end
```

`fifo_settings` selects `orders.fifo`. `group` keeps each account's jobs in
order. `dedup_by` [filters duplicates](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/APIReference/API_SendMessage.html)
by account and order ID for five minutes. Use lambdas for dynamic keys.
Strings and symbols are literal values.

By default, `group` is the queue name and `dedup_by` is a fresh UUID.
New FIFO messages don't support per-message delays.

### Fair queues

Use `fair_group` on Standard queues to keep a busy customer from delaying
others. Jobs for the same customer can run in parallel.

```ruby
class CustomerReportJob < ApplicationJob
  queue_as :reports
  fair_group { "customer-#{arguments.first}" }

  def perform(customer_id)
    Customer.find(customer_id).generate_report!
  end
end
```

Declare `fair_group` after `fifo_settings` if you need both. `fifo_settings`
clears any previous or inherited fair group.

### Continuations

[Active Job Continuations](https://api.rubyonrails.org/classes/ActiveJob/Continuable.html)
require Active Job 8.1+ and a Standard queue. Advance the cursor after each
page so another worker can resume the export after a graceful shutdown.

```ruby
class ExportReportJob < ApplicationJob
  include ActiveJob::Continuable

  def perform(report_id, page_count)
    step :export, start: 1 do |page|
      while page.cursor <= page_count
        ReportExporter.write_page(report_id, page.cursor)
        page.advance!
      end
    end
  end
end
```

## Retries and failures

Handle errors with `retry_on`, `discard_on` or `retry_job`.

```ruby
class SyncAccountJob < ApplicationJob
  retry_on Net::OpenTimeout, wait: :polynomially_longer, attempts: 5

  def perform(account_id)
    AccountSync.call(account_id)
  end
end
```

With `enqueue_after_transaction_commit` enabled, call `retry_job` after the
transaction commits to preserve the queue and delay.

On Standard queues, Rails retries preserve job state and the fair group.
Retries can wait up to 12 hours. Make jobs idempotent. If a worker stops
after sending a retry, both copies may run.

Retries on the same FIFO queue keep their place. Processing time counts
toward the 12-hour visibility limit. FIFO jobs share one attempt count across
`retry_on` handlers. Moving to Standard keeps that count but drops the group.

For unhandled errors, the worker retries the original input. `--tries`
includes the first run (default 1). Worker retries stop when Rails discards
the job or exhausts `retry_on`.

The Agent can count a delivery before the job runs. When the count is
available, Standard queues allow two deliveries per message, or three for
retries delayed more than 15 minutes. FIFO queues use the highest of two,
`--tries` and the job's `retry_on` limits. `attempts: :unlimited` removes
the FIFO limit. Above the limit, the worker reports `DeliveryLimitExceeded`
without running the job.

The worker acknowledges and skips malformed JSON in the job body. An
unsupported job schema stops the worker without acknowledging the message
and can block its FIFO group. Check that producers and workers use
compatible job formats.

A manual retry from **Failed Jobs** in the Cloud dashboard resets attempts
and keeps the saved cursor. FIFO jobs get a new position. Cloud may omit
the fair group.

## Configuration

To restrict the worker, list allowed job classes by name.

```ruby
# config/environments/production.rb
config.managed_queues.allowed_job_classes = %w[GenerateReportJob ProcessOrderJob]
```

`bin/rails managed_queues:install` generates `bin/jobs` if it's missing.
Run `bundle exec managed-queues --help` for worker options.

Use `:async` locally.

```ruby
# config/environments/development.rb
config.active_job.queue_adapter = :async
```

## Migrating from laravel-cloud-rails

Check jobs, base classes and concerns for old declarations.

```sh
rg 'LaravelCloud::Queue::MessageAttributes|message_group_id|message_deduplication_id|cloud_message_' app lib
```

```ruby
# Before
include LaravelCloud::Queue::MessageAttributes
queue_as "orders.fifo"
message_group_id { "account-#{arguments.first}" }
message_deduplication_id { "account-#{arguments.first}-order-#{arguments.last}" }

# After
fifo_settings queue: :orders,
              group: -> { "account-#{arguments.first}" },
              dedup_by: -> { "account-#{arguments.first}-order-#{arguments.last}" }
```

For Standard queues, replace `message_group_id` with `fair_group`.
Legacy settings raise `ManagedQueues::InvalidDispatch` on new enqueues
and moves to another FIFO queue.
Migrate custom `cloud_message_*` methods too. The adapter ignores them.

Pause producers and drain queues with the old workers. Handle old Failed Jobs
separately. Verify the new worker command and Agent access before switching
producers from `:cloud` to `:managed_queues`.

## Development

From the gem directory, run `bundle install` and `bundle exec rake test`.

## License

[MIT](LICENSE)
