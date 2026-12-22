# Managed Queues for Active Job

Run Rails jobs on Laravel Cloud Managed Queues with Ruby 3.3+ and
Active Job 7.1 through 8.x. Choose Standard for independent or resumable
work and FIFO for ordering within a group.

## Quick start

Copy the source into `gems/managed_queues`, add it to your
Gemfile, then run `bundle install` and deploy the source with your app.

```ruby
gem "managed_queues", path: "gems/managed_queues"
```

Before switching producers, confirm that Cloud will run
`bundle exec managed-queues work` with access to the Agent.
Cloud's existing Rails integration invokes `bundle exec laravel-cloud queue:work`.
[Laravel Cloud Managed Queues](https://laravel.com/cloud/docs/queues)

Set `config.active_job.queue_adapter = :managed_queues` in your production
environment before Rails loads your jobs. Start with a Standard default
queue and give both the app and the worker SQS send permission.

```ruby
# app/jobs/report_job.rb
class ReportJob < ApplicationJob
  def perform(report_id)
    Rails.logger.info("Generating report #{report_id}")
  end
end
```

From the app root in your configured Cloud environment, enqueue a report
and start the worker. Look for `Generating report 42` in its log.

```sh
bin/rails runner 'abort "Enqueue failed" unless ReportJob.perform_later(42)'
bundle exec managed-queues work
```

For local Rails jobs, use `:async` in development or `:test` in tests.
To exercise this worker, use a Cloud Agent socket or local Agent and SDK stubs.

## Queues and batch jobs

Active Job's default queue maps to your Cloud default. Use `queue_as`
or `set(queue: ...)` for a named queue. New Standard jobs can wait up to
15 minutes. New FIFO enqueues reject a positive delay.

```ruby
jobs = [ReportJob.new(43), ReportJob.new(44).set(wait: 5.minutes)]
ActiveJob.perform_all_later(jobs)
```

The adapter validates the group before sending. A batch can succeed in part.
Check each job's `successfully_enqueued?` and `enqueue_error`. A rejected
or unconfirmed FIFO entry stops later batches for that queue. The adapter
continues with other queues. Each batch request gets one attempt. Check
for existing copies after a lost response before resubmitting. Individual
sends follow the AWS SDK retry settings.

Batch new jobs from `perform`. Use `retry_job` for the running job itself.
Including it in a batch raises `ManagedQueues::InvalidDispatch`.
If you override `serialize`, keep the fields and types the worker expects.
The adapter checks the encoded body before sending.

### FIFO

Use a queue ending in `.fifo` to order jobs within a group and deduplicate
messages with the same key.

```ruby
class ProcessOrderJob < ApplicationJob
  fifo_settings queue: "orders",
                group: -> { "account-#{arguments.first}" },
                dedup_by: -> { "account-#{arguments.first}-order-#{arguments.last}" }

  def perform(account_id, order_id)
    Rails.logger.info("Processing order #{order_id} for account #{account_id}")
  end
end

ProcessOrderJob.perform_later(7, 89)
```

Without custom keys, the queue name serves as the group and each send gets
a new deduplication ID. Group IDs on both queue types allow up to 128 ASCII
letters, digits, and supported punctuation. [SQS SendMessage](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/APIReference/API_SendMessage.html#API_SendMessage_RequestParameters)

Strings and symbols set constant keys. Use a proc, as above, to compute
a key from the job's arguments.

Moving to another queue breaks the original ordering. `set(queue: :orders)`
selects Standard and raises `InvalidDispatch` for the example above because
it supplies a deduplication key.

### Fair queues

Set a Standard group per customer to keep a busy customer's queue traffic
from delaying other customers. Jobs in a group can run in parallel.
[Amazon SQS fair queues](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-fair-queues.html)

```ruby
class CustomerReportJob < ApplicationJob
  queue_as :reports
  fair_group { "customer-#{arguments.first}" }

  def perform(customer_id, report_id)
    Rails.logger.info("Generating report #{report_id} for customer #{customer_id}")
  end
end

CustomerReportJob.perform_later(7, 41)
CustomerReportJob.perform_later(8, 42)
```

`fair_group` takes a value or block and follows the same key rules.
Pass `nil` to clear it. Declare `fair_group` after `fifo_settings` when
a class needs both settings. `fifo_settings` clears an earlier or inherited
fair group. A FIFO enqueue uses its FIFO group or the queue name.

Standard retries and resumed Continuations reuse the saved group.
A retry that moves from FIFO to Standard carries no group.

### Continuations

Use Active Job 8.1+ and a Standard queue. Advance the cursor after each
unit so a new worker resumes from the last saved position. An abrupt stop
can lose unsaved progress. [Active Job Continuations](https://api.rubyonrails.org/classes/ActiveJob/Continuable.html)

```ruby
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

ExportReportJob.perform_later(42, 10)
```

## Retries and recovery

Use Rails `retry_on`, `discard_on` or `retry_job`. A Standard Rails retry
sends updated job state with a delay up to 12 hours. Once SQS accepts the
replacement, later errors cannot cancel it and the adapter rejects further
`retry_job` calls in that execution. A stop between the send and the
original ACK can leave both messages runnable, so make jobs idempotent.

A FIFO retry on the same queue defers release until the job finishes.
A later handler can change the delay or move queues. Discard, exhaustion,
or an unhandled error cancels a pending release. The available delay comes
from the 12-hour SQS visibility window starting at `ReceiveMessage`,
including time spent waiting and running.

On FIFO, all `retry_on` handlers share one attempt count, even if the job
later moves to a Standard queue.

For unhandled errors, `--tries` counts attempts including the first run
(default 1). The worker retries the original input after `--backoff`
seconds (0–900). `InvalidDispatch`, Rails discard and retry exhaustion
skip worker retries.

The Agent's receive count can increase before a job runs. It can also reset.
If the count exceeds the delivery limit, the worker fails the decoded job
before `perform`.
Standard allows two deliveries, or three for retries delayed more than
15 minutes. FIFO uses the highest of two, `--tries` and the job's `retry_on`
limits. `attempts: :unlimited` removes the FIFO limit.

### Failed Jobs

Before retrying in the Dashboard, check for side effects and duplicate
messages. Manual retry clears the schedule and retry counters, keeps the
saved continuation cursor and gives FIFO jobs a new position. The saved
body keeps `fair_group_id`. Cloud makes the send, so a Dashboard retry
may lose the SQS group.

## Worker options and diagnosis

`bin/rails managed_queues:install` creates `bin/jobs` with the same flags as
`managed-queues work`. The installer preserves an existing script.
`bin/rails managed_queues:start` uses defaults and follows
`config.rake_eager_load`.

- `--queue NAME` is accepted for compatibility. The Agent chooses the queue.
- `--max-jobs N` counts acknowledged deliveries.
- `--max-time SECONDS` limits when new polls start.
- TERM or INT stops new polls and lets the current job finish or checkpoint.
  The worker also exits when the Agent returns an empty poll.

For startup errors, check `LARAVEL_CLOUD_MANAGED_QUEUES_CONFIG`. Producers
and workers need `connection.prefix`. Workers also need the enabled Agent
and its Unix socket. For missing Dashboard events, check
`LARAVEL_CLOUD_LOG_SOCKET` and subscribe to `agent_result.managed_queues`
to inspect ACK outcomes.

The worker acknowledges and skips a JSON syntax error inside a valid
delivery. It stops before ACK on unsupported job schemas or an invalid
Agent response. An unsupported schema can block its FIFO group. If the error
recurs, align the producer and worker job formats, then check Failed Jobs
for deliveries over the limit.

Set `config.managed_queues.allowed_job_classes` to exact class names.
`nil` permits any Active Job class and `[]` denies all. Outside Rails,
set the list with `ManagedQueues.configure`.

## Migrate from laravel-cloud-rails

Start with empty queues or pause producers and drain with the old
workers. Keep old Failed Jobs separate.

Remove `include LaravelCloud::Queue::MessageAttributes` from your jobs.
For Standard queues, change `message_group_id` to `fair_group`. Older
messages without a saved group retry without a tenant key. For FIFO,
use `fifo_settings` with the same group and deduplication keys.

Confirm the new worker command and Agent access before switching
producers from `:cloud` to `:managed_queues`.

To roll back, pause producers, drain with the new workers, then restore
the old adapter and worker.

## Development

Run `bundle install` and `bundle exec rake test`. The Rails integration
suite uses SDK stubs and Unix sockets.

```sh
BUNDLE_GEMFILE=gemfiles/rails81.gemfile bundle install
BUNDLE_GEMFILE=gemfiles/rails81.gemfile bundle exec rake test
BUNDLE_GEMFILE=gemfiles/rubocop.gemfile bundle install
BUNDLE_GEMFILE=gemfiles/rubocop.gemfile bundle exec rubocop
```

Use `gemfiles/railsmain.gemfile` with Ruby 4.0 to test Rails main. Leave
`ACTIVE_JOB_VERSION` unset for that bundle.

[MIT](LICENSE)
