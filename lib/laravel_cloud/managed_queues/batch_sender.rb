# frozen_string_literal: true

module LaravelCloud
  module ManagedQueues
    class BatchSender
      MAX_MESSAGES = 10
      MAX_BYTES = 1_048_576

      def initialize(config, sqs:, events:)
        @config = config
        @sqs = sqs
        @events = events
        @client_lock = Mutex.new
      end

      def send_all(messages)
        messages.group_by(&:queue_url).sum do |queue_url, queue_messages|
          send_batches(queue_url, queue_messages)
        end
      end

      private

      def send_batches(queue_url, messages)
        fifo = Configuration.fifo?(queue_url)
        skip_error = nil
        batches(messages).sum do |batch|
          if skip_error
            batch.each { |message| reject_job(message.job, skip_error) }
            next 0
          end

          confirmed = send_batch(queue_url, batch)
          if fifo && confirmed < batch.size
            skip_error = ActiveJob::EnqueueError.new(
              "Managed Queues skipped the FIFO batch because an earlier batch for this queue was not fully confirmed"
            )
          end
          confirmed
        end
      end

      def batches(messages)
        batches = [[]]
        bytes = 0
        messages.each do |message|
          size = message.params.fetch(:message_body).bytesize
          if batches.last.size == MAX_MESSAGES || bytes + size > MAX_BYTES
            batches << []
            bytes = 0
          end
          batches.last << message
          bytes += size
        end
        batches
      end

      def send_batch(queue_url, batch)
        entries = batch.map.with_index { |message, index| message.params.merge(id: index.to_s) }
        response = begin
          client = sqs_client
          client.send_message_batch(queue_url:, entries:)
        rescue StandardError => cause
          # SDK parameter validation happens before any request is sent.
          raise if client && cause.is_a?(ArgumentError)

          error = ActiveJob::EnqueueError.new("Managed Queues could not confirm the batch enqueue (#{cause.class})")
          batch.each { |message| reject_job(message.job, error) }
          return 0
        end

        apply_response(batch, response)
      end

      def sqs_client
        # A lost response can hide accepted messages from the first attempt.
        @client_lock.synchronize { @sqs ||= Aws::SQS::Client.new(**@config.sqs_options, max_attempts: 1, retry_limit: 0) }
      end

      def apply_response(batch, response)
        successful = response.successful.to_h { |entry| [entry.id, entry.message_id] }
        rejected = response.failed.to_h { |entry| [entry.id, entry.code] }
        batch.each_with_index.count do |message, index|
          id = index.to_s
          if (message_id = successful[id])
            accept_job(message, message_id)
          else
            code = rejected[id]
            reason = code ? "SQS rejected the job in the batch (#{code})" : "SQS did not confirm the job"
            reject_job(message.job, ActiveJob::EnqueueError.new(reason))
          end
        end
      end

      def accept_job(message, message_id)
        job = message.job
        job.provider_job_id = message_id
        job.enqueue_error = nil
        job.successfully_enqueued = true
        @events.emit("queued", message.queue)
        true
      end

      def reject_job(job, error)
        job.provider_job_id = nil
        job.successfully_enqueued = false
        job.enqueue_error = error
        false
      end
    end
    private_constant :BatchSender
  end
end
