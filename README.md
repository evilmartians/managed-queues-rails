# Active Job for Laravel Cloud

Run background jobs from your Rails app on Laravel Cloud Managed Queues.
Use Standard queues for resumable jobs and FIFO queues for ordered work.

## Requirements

- Ruby 3.3 or later and Active Job 7.1 through 8.x.
- A Laravel Cloud managed queue, a worker with Cloud Agent access, and
  permission to send messages from both the app and the worker.

## Installation

The gem is currently distributed as source. Copy it into
`gems/activejob-laravel-cloud` in your app and add it to your bundle.

```ruby
# Gemfile
gem "activejob-laravel-cloud", path: "gems/activejob-laravel-cloud"
```

Run `bundle install` and deploy the source with your app.

## Setup

Set the adapter before Rails loads your job classes. Start with a Standard
queue as your environment's default.

```ruby
# config/environments/production.rb
Rails.application.configure do
  config.active_job.queue_adapter = :laravel_cloud
end
```

Add a job that writes to the worker log.

```ruby
# app/jobs/report_job.rb
class ReportJob < ApplicationJob
  def perform(report_id)
    Rails.logger.info("Generating report #{report_id}")
  end
end
```

From the app root on your configured environment, enqueue the job and run
the worker.

```sh
bin/rails runner 'abort "Enqueue failed" unless ReportJob.perform_later(42)'
bundle exec activejob-laravel-cloud work --max-jobs 1
```

Look for `Generating report 42` in the worker log. The worker exits when
the Agent returns an empty poll, even without `--max-jobs`.

## Dispatching jobs

Active Job's default queue maps to the environment's default managed queue.
Set `queue_as` on a class or `set(queue: ...)` at the call site to choose a
named queue. New Standard jobs support delays up to 15 minutes.

```ruby
ReportJob.perform_later(43)
ReportJob.set(wait: 5.minutes).perform_later(44)

jobs = [45, 46, 47].map { |id| ReportJob.new(id) }
ActiveJob.perform_all_later(jobs)
```

The adapter validates its entire group before sending. SQS can accept only
some entries. Check each job's `successfully_enqueued?` and `enqueue_error`.
If a response goes missing, check for existing copies before resubmitting.

You can batch new jobs from `perform`. Including the running job raises
`LaravelCloud::ManagedQueues::InvalidDispatch` before the adapter sends the
group. Use `retry_job` to retry that job. A Rails handler such as
`retry_on StandardError` can catch the exception and schedule a retry.

## Standard or FIFO?

Choose Standard for independent jobs and use idempotent operations in case
of redelivery. Choose a queue ending in `.fifo` when jobs for the same
account must keep their order. FIFO orders messages within each group and
deduplicates sends with the same deduplication ID. New FIFO messages cannot
be delayed.

```ruby
# app/jobs/process_order_job.rb
class ProcessOrderJob < ApplicationJob
  include LaravelCloud::ManagedQueues::MessageAttributes

  queue_as "orders.fifo"
  message_group_id { "account-#{arguments.first}" }
  message_deduplication_id { "order-#{arguments.last}" }

  def perform(account_id, order_id)
    Rails.logger.info("Processing order #{order_id} for account #{account_id}")
  end
end
```

`ProcessOrderJob.perform_later(7, 89)` uses group `account-7`. The queue
name is the default group. Moving a job to another queue breaks its original
ordering.

### Resume a Standard job

[Active Job Continuations](https://api.rubyonrails.org/classes/ActiveJob/Continuable.html)
require Active Job 8.1 or later. Use a cursor for the next unit of work.

```ruby
# app/jobs/export_report_job.rb
class ExportReportJob < ApplicationJob
  include ActiveJob::Continuable

  def perform(report_id, page_count)
    step(:prepare) { Rails.logger.info("Preparing export #{report_id}") }

    step(:publish, start: 1) do |page|
      while page.cursor <= page_count
        Rails.logger.info("Publishing page #{page.cursor} of report #{report_id}")
        page.advance!
      end
    end
  end
end
```

Enqueue `ExportReportJob.perform_later(42, 10)` on Standard. When a graceful
stop saves the cursor after page 6, the next worker skips preparation and
starts at page 7. An abrupt stop can lose unsaved progress. FIFO queues
reject Continuations.

## Retries and recovery

Use Rails `retry_on` and `discard_on` for job-specific policies. Rails retry
delays can reach 12 hours on both queue types.

On Standard, a retry sends a new message with the updated job data. If the
worker stops after sending it but before acknowledging the original, the
job can run twice. Once SQS accepts a replacement, later errors cannot
cancel it. The adapter rejects further retries during the same execution.

On the same FIFO queue, a retry keeps the original message and its position.
The retry stays pending until the job finishes. A later `retry_job` can
change the delay or move the job to another queue. The adapter cancels the
pending retry if Rails discards the job, retries run out, or an error goes
unhandled. A handler can still request a new retry.

For unhandled errors, `--tries` sets the worker's attempt budget including
the first run and defaults to 1. `--backoff` adds 0–900 seconds before a
worker retry, which uses the incoming payload. Rails discard or exhaustion
ends worker retries. The worker closes Standard messages above a receive
count of 2, or 3 for long retries. FIFO shares the delivery count across
Rails handlers and uses the highest of 2, `--tries` and the declared Rails
retry limits. With `:unlimited`, FIFO has no cap. FIFO receive counts can
reset, so the configured limit is not a strict execution cap.

Before retrying from Failed Jobs, check for side effects and other copies.
The saved body clears the schedule and retry counters while keeping the
incoming continuation cursor. A manual FIFO replay gets a new position.
Malformed JSON is acknowledged and skipped. An unsupported job schema
stops the worker without acknowledgment.

## Worker configuration

Cloud supplies `LARAVEL_CLOUD_MANAGED_QUEUES_CONFIG`. Both processes need a
`connection.prefix`. The worker also needs an enabled Agent and its Unix
socket. The Agent selects the queue. The optional `--queue NAME` is not a
filter. `--max-jobs` counts acknowledged deliveries and `--max-time` limits
when new polls start. On TERM or INT the worker stops starting polls so
the current job can finish or checkpoint.

To restrict execution, allow exact job class names.

```ruby
# config/initializers/managed_queues.rb
LaravelCloud::ManagedQueues.configure do |config|
  config.allowed_job_classes = %w[ReportJob ExportReportJob ProcessOrderJob]
end
```

For missing Dashboard events, check `LARAVEL_CLOUD_LOG_SOCKET`. Subscribe
to `agent_result.laravel_cloud` to diagnose acknowledgments independently
of job outcomes.

## Migrating from laravel-cloud-rails

Switch producers to `:laravel_cloud` and workers to the command in
[Setup](#setup). Keep legacy workers and Failed Jobs isolated. Start with
empty queues for the new release or pause producers and drain the old
queues before switching. To roll back, pause submissions, drain new
deliveries with the new workers, then restore the old producer and worker.

## Development

Run `bundle install` and `bundle exec rake test`. The integration bundle
adds Rails 8.1 and runs the CLI from source.

```sh
BUNDLE_GEMFILE=test/integration/Gemfile bundle install
BUNDLE_GEMFILE=test/integration/Gemfile bundle exec rake test
```

Tests use SQS stubs and Unix sockets. Run CI's lint checks with
`BUNDLE_GEMFILE=gemfiles/rubocop.gemfile bundle exec rubocop` after
installing that bundle.

## License

[MIT](LICENSE)
