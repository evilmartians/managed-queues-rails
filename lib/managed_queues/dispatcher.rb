# frozen_string_literal: true

require "aws-sdk-sqs"
require "json"
require "securerandom"
require "time"

module ManagedQueues
  class Dispatcher
    MAX_RETRY_DELAY_SECONDS = 43_200

    PreparedDispatch = Data.define(:job, :queue, :queue_url, :params, :release_delay)
    private_constant :PreparedDispatch

    def initialize(config = Configuration.new, sqs: nil, events: Events.new(config.log_socket))
      @config = config
      @events = events
      @sqs = sqs
      @batch_sender = BatchSender.new(config, sqs:, events:)
      @client_lock = Mutex.new
    end

    def dispatch(job, timestamp: nil)
      execution = Execution.current_for(job)
      return dispatch_job(job, timestamp:) unless execution

      execution.with_dispatch { dispatch_job(job, timestamp:, execution:) }
    end

    def dispatch_all(jobs)
      execution = Execution.current
      if execution && jobs.any? { |job| execution.matches?(job) }
        raise InvalidDispatch, "Use retry_job to reschedule the running job"
      end

      # Clear the whole batch before serialization can fail on any one job.
      jobs.each do |job|
        job.successfully_enqueued = false
        job.enqueue_error = nil
        job.provider_job_id = nil
      end

      messages = jobs.map do |job|
        message = prepare_dispatch(job)
        if message.params.fetch(:message_body).bytesize > BatchSender::MAX_BYTES
          raise InvalidDispatch, "Managed Queues supports at most #{BatchSender::MAX_BYTES} bytes per batched message"
        end

        message
      end
      @batch_sender.send_all(messages)
    end

    def retry_delivery(message, delivery:, backoff:, execution:)
      body = message.worker_retry_body(at: Time.now.utc, backoff: backoff, attempts: execution.attempts)
      # An explicit zero overrides the queue's default delay.
      params = {queue_url: delivery.queue_url, message_body: body, delay_seconds: backoff}
      params[:message_group_id] = message.fair_group_id if message.fair_group_id
      send_message(execution, queue: delivery.queue, worker_retry: true, **params)
    rescue ActiveJob::EnqueueError => error
      ManagedQueues.log_warning(
        "worker retry failed job_error=#{execution.error.class} send_error=#{error.cause.class} " \
        "queue=#{delivery.queue.inspect} job_id=#{execution.job_id.inspect}"
      )
    end

    private

    def dispatch_job(job, timestamp:, execution: nil)
      job.enqueue_error = nil
      # A retry still belongs to the current delivery until SQS accepts a replacement.
      job.provider_job_id = nil unless execution

      dispatch = prepare_dispatch(job, timestamp:, execution:)
    rescue ActiveJob::EnqueueError, InvalidDispatch => error
      # Rails may swallow a serialization error before we reach the SDK.
      execution&.enqueue_failed!(error, uncertain: false)
      raise
    else
      return execution.schedule_release!(dispatch.release_delay) if dispatch.release_delay

      send_message(execution, queue: dispatch.queue, job:, queue_url: dispatch.queue_url, **dispatch.params)
    end

    def prepare_dispatch(job, timestamp: nil, execution: nil)
      data = serialize(job, timestamp, execution)
      queue = queue_for(job, data)
      queue_url = @config.queue_url(queue)
      seconds = delay_seconds(data)

      fifo = Configuration.fifo?(queue)
      if fifo && ManagedQueues.continuable?(job.class)
        raise InvalidDispatch, "Active Job Continuations are unsupported on FIFO queues"
      end

      if fifo && execution&.fifo_queue_url == queue_url
        release_delay = fifo_release_delay(execution, seconds)
        return PreparedDispatch.new(job:, queue:, queue_url:, params: nil, release_delay:)
      end

      attributes =
        if fifo
          fifo_attributes(job, queue, execution, seconds)
        else
          standard_attributes(job, execution, seconds)
        end
      body = job_body(job, data, execution, fair_group_id: fifo ? nil : attributes[:message_group_id])
      PreparedDispatch.new(job:, queue:, queue_url:, params: {message_body: body, **attributes}, release_delay: nil)
    end

    def send_message(execution, queue:, job: nil, worker_retry: false, **params)
      # FIFO releases need no credentials. Keep the lock off the network send.
      client = @client_lock.synchronize { @sqs ||= Aws::SQS::Client.new(**@config.sqs_options) }
      response = client.send_message(**params)
    rescue StandardError => cause
      error = ActiveJob::EnqueueError.new("Managed Queues could not send the job (#{cause.class})")
      if execution
        uncertain = !client.nil? && !send_rejected?(cause)
        execution.enqueue_failed!(error, uncertain:, worker_retry:)
      end
      raise error
    else
      execution&.replacement_accepted!
      job.provider_job_id = response.message_id if job
      @events.emit("queued", queue)
    end

    # Only a clear rejection on the first attempt makes another send safe.
    # An earlier attempt may have succeeded even if the SDK later reports an error.
    def send_rejected?(error)
      return false unless error.is_a?(Aws::SQS::Errors::ServiceError)

      request = error.context
      return false if request&.operation_name != :send_message || request.retries != 0
      return false unless (400..499).cover?(request.http_response&.status_code)

      # AccessDenied is shared across operations and is generated dynamically by the SDK.
      return true if error.code == "AccessDenied"
      return false if error.code == "RequestTimeout"

      response_rejected?(request, error.code)
    end

    def response_rejected?(request, code)
      response = request.http_response
      sender = response.headers["x-amzn-query-error"].to_s.end_with?(";Sender")
      if code == "InvalidParameterValue" || code == "MissingParameter"
        return response.status_code == 400 && sender
      end

      names = Array(request.operation&.errors).map { |reference| reference.shape.name }
      names.include?(code) || (sender && names.include?(query_error_type(response)))
    end

    def query_error_type(response)
      # The SDK uses the Query code from the header. The JSON type names the modeled error.
      body = response.body_contents
      return unless body.is_a?(String)

      data = JSON.parse(body)
      type = data["__type"] if data.is_a?(Hash)
      type.rpartition("#").last if type.is_a?(String)
    rescue JSON::ParserError, EncodingError, IOError, SystemCallError
      nil
    end

    def queue_for(job, data)
      queue = data["queue_name"]
      valid_name = queue.is_a?(Symbol) || (queue.is_a?(String) && queue.valid_encoding?)
      raise InvalidDispatch, "Invalid queue_name in Managed Queues job body", cause: nil unless valid_name

      queue = queue.to_s
      default_queue = job.class.queue_name_from_part(job.class.default_queue_name)
      (queue == default_queue) ? @config.default_queue : queue
    end

    def standard_attributes(job, execution, seconds)
      limit = execution ? MAX_RETRY_DELAY_SECONDS : MAX_DELAY_SECONDS
      if seconds > limit
        raise InvalidDispatch, "Managed Queues supports delays up to #{limit} seconds for this enqueue, " \
          "requested #{seconds} seconds"
      end

      attributes = {}
      # A retry keeps the saved group even if the job changed its arguments.
      group = execution ? execution.fair_group_id : standard_group(job)
      attributes[:message_group_id] = group if group
      attributes[:delay_seconds] = [seconds, MAX_DELAY_SECONDS].min if seconds.positive?
      attributes
    end

    def standard_group(job)
      reject_legacy_attributes!(job)
      return unless job.is_a?(MessageAttributes)
      return job.managed_queues_fair_group_id unless job.managed_queues_fair_group_resolver.nil?

      raise InvalidDispatch, "Message deduplication requires a FIFO queue" if job.managed_queues_fifo_deduplication_id
    end

    def job_body(job, data, execution, fair_group_id:)
      payload = {"uuid" => job.job_id, "displayName" => job.class.name, "data" => data}
      payload["fair_group_id"] = fair_group_id if fair_group_id
      payload["worker_retries"] = execution.worker_retries if execution&.worker_retries

      Message.encode(payload)
    end

    def fifo_attributes(job, queue, execution, seconds)
      raise InvalidDispatch, "New FIFO messages do not support per-message delays" if seconds.positive?

      reject_legacy_attributes!(job)
      if job.is_a?(MessageAttributes)
        group = job.managed_queues_fifo_group_id
        deduplication = job.managed_queues_fifo_deduplication_id unless execution
      end

      {message_group_id: group || queue, message_deduplication_id: deduplication || SecureRandom.uuid}
    end

    def reject_legacy_attributes!(job)
      return unless defined?(::LaravelCloud::Queue::MessageAttributes)
      return unless job.is_a?(::LaravelCloud::Queue::MessageAttributes)

      job_class = job.class
      return if job_class.cloud_message_group_id_resolver.nil? && job_class.cloud_message_deduplication_id_resolver.nil?

      raise InvalidDispatch, "Use fair_group or fifo_settings instead of Laravel Cloud message attributes"
    end

    def fifo_release_delay(execution, seconds)
      raise InvalidDispatch, "A FIFO retry requires a known receive count" if execution.receive_count.nil?
      if seconds > MAX_RETRY_DELAY_SECONDS
        raise InvalidDispatch, "FIFO retries support up to #{MAX_RETRY_DELAY_SECONDS} seconds, " \
          "requested #{seconds} seconds"
      end

      [seconds, 0].max
    end

    def serialize(job, timestamp, execution)
      # Rails supplies the Float for the Time already on the job. Keep the serialized precision when they agree.
      override = Time.at(timestamp).utc if !timestamp.nil? && timestamp != job.scheduled_at&.to_f
      data = job.serialize
      execution&.check_serialization!
      raise InvalidDispatch, "Invalid job body for Managed Queues", cause: nil unless data.is_a?(Hash)

      override ? data.merge("scheduled_at" => override.iso8601(9)) : data
    end

    def delay_seconds(data)
      scheduled_at = data["scheduled_at"]
      return 0 unless scheduled_at

      Message.seconds_until(Time.iso8601(scheduled_at), from: Time.iso8601(data.fetch("enqueued_at")))
    rescue ArgumentError, TypeError, KeyError
      raise InvalidDispatch, "Invalid job schedule for Managed Queues", cause: nil
    end
  end
end
