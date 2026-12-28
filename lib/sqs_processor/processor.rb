require 'aws-sdk-sqs'
require 'json'
require 'logger'
require 'dotenv'
require 'optparse'

# Load environment variables
Dotenv.load

module SQSProcessor
  class Processor
    attr_reader :sqs_client, :queue_url, :logger

    def initialize(queue_url:, aws_access_key_id:, aws_secret_access_key:, aws_region: 'us-east-1',
                   aws_session_token: nil, max_messages: 10, visibility_timeout: 30, logger: nil)
      @queue_url = queue_url
      @max_messages = max_messages
      @visibility_timeout = visibility_timeout
      @shutdown_requested = false

      setup_logger(logger)
      setup_sqs_client(aws_access_key_id, aws_secret_access_key, aws_session_token, aws_region)
      setup_signal_handlers

      raise 'Queue URL is required.' unless @queue_url
    end

    def setup_logger(custom_logger = nil)
      @logger = custom_logger || Logger.new(STDOUT)
      @logger.level = Logger::INFO
      @logger.formatter = proc do |severity, datetime, progname, msg|
        "#{datetime.strftime('%Y-%m-%d %H:%M:%S')} [#{severity}] #{msg}\n"
      end
    end

    def setup_sqs_client(aws_access_key_id, aws_secret_access_key, aws_session_token, aws_region)
      credentials = Aws::Credentials.new(aws_access_key_id, aws_secret_access_key, aws_session_token)
      @sqs_client = Aws::SQS::Client.new(
        region: aws_region,
        credentials: credentials
      )
    end

    def setup_signal_handlers
      Signal.trap('TERM') do
        logger.info 'Received SIGTERM, initiating graceful shutdown...'
        @shutdown_requested = true
        # Immediately interrupt any blocking operations
        Thread.main.raise Interrupt.new
      end

      Signal.trap('INT') do
        logger.info 'Received SIGINT, initiating graceful shutdown...'
        @shutdown_requested = true
        # Immediately interrupt any blocking operations
        Thread.main.raise Interrupt.new
      end

      Signal.trap('QUIT') do
        logger.info 'Received SIGQUIT, initiating graceful shutdown...'
        @shutdown_requested = true
        # Immediately interrupt any blocking operations
        Thread.main.raise Interrupt.new
      end
    end

    def process_messages
      logger.info 'Starting SQS message processing...'
      logger.info "Queue URL: #{@queue_url}"
      logger.info "Max messages per batch: #{@max_messages}"
      logger.info "Visibility timeout: #{@visibility_timeout} seconds"

      loop do
        break if @shutdown_requested

        receive_messages
        sleep 1 # Small delay between polling cycles
      rescue Interrupt
        logger.info 'Interrupted, initiating graceful shutdown...'
        @shutdown_requested = true
        break
      rescue StandardError => e
        logger.error "Error in message processing loop: #{e.message}"
        logger.error e.backtrace.join("\n")
        sleep 5 # Longer delay on error
      end

      logger.info 'Graceful shutdown completed.'
    end

    def receive_messages
      response = @sqs_client.receive_message(
        queue_url: @queue_url,
        max_number_of_messages: @max_messages,
        visibility_timeout: @visibility_timeout,
        wait_time_seconds: 20 # Long polling
      )

      if response.messages.empty?
        logger.debug 'No messages received'
        return
      end

      logger.info "Received #{response.messages.length} message(s)"

      response.messages.each do |message|
        break if @shutdown_requested

        process_single_message(message)
      end
    rescue Interrupt
      logger.info 'Interrupted during message reception...'
      raise
    end

    def process_single_message(message)
      logger.info "Processing message: #{message.message_id}"

      begin
        # Parse message body; never log it, it can carry secrets and PII
        body = JSON.parse(message.body)
        logger.info "Message received: #{message_metadata(message, body)}"

        # Call the hook method that should be implemented by the host application
        result = handle_message(body)

        if result
          # Delete the message from queue after successful processing
          delete_message(message)
          logger.info "Successfully processed and deleted message: #{message.message_id}"
        else
          logger.warn "Message processing returned false, keeping message in queue: #{message.message_id}"
        end
      rescue JSON::ParserError => e
        # The parser error message quotes the body, so log only its class
        logger.error "Failed to parse message body as JSON (#{e.class}): #{message_metadata(message)}"
        # Keep message in queue for manual inspection
      rescue StandardError => e
        # Handler errors can quote the body, so log only the error class
        logger.error "Error processing message (#{e.class}): #{message_metadata(message)}"
        logger.error e.backtrace.join("\n") if e.backtrace
        # Keep message in queue for retry
      end
    end

    EVENT_TYPE_KEYS = %w[event_type event type action].freeze
    SAFE_EVENT_TYPE = /\A[\w.:-]{1,64}\z/.freeze

    # Safe metadata only: id, queue, event type and body size
    def message_metadata(message, body = nil)
      metadata = {
        message_id: message.message_id,
        queue: queue_name,
        body_bytes: message.body.to_s.bytesize
      }
      event_type = extract_event_type(body)
      metadata[:event_type] = event_type if event_type
      metadata.map { |key, value| "#{key}=#{value}" }.join(' ')
    end

    def queue_name
      @queue_url.to_s.split('/').last
    end

    def extract_event_type(body)
      return unless body.is_a?(Hash)

      value = EVENT_TYPE_KEYS.map { |key| body[key] }.find { |v| v.is_a?(String) }
      value if value&.match?(SAFE_EVENT_TYPE)
    end

    # Hook method that should be implemented by the host application
    # Override this method in your subclass to implement custom message processing
    def handle_message(message, body)
      logger.warn 'handle_message method not implemented. Override this method in your subclass.'
      false
    end

    def delete_message(message)
      @sqs_client.delete_message(
        queue_url: @queue_url,
        receipt_handle: message.receipt_handle
      )
    rescue StandardError => e
      logger.error "Failed to delete message #{message.message_id}: #{e.message}"
    end

    def get_queue_attributes
      response = @sqs_client.get_queue_attributes(
        queue_url: @queue_url,
        attribute_names: ['All']
      )

      attributes = response.attributes
      logger.info 'Queue attributes:'
      logger.info "  Approximate number of messages: #{attributes['ApproximateNumberOfMessages']}"
      logger.info "  Approximate number of messages not visible: #{attributes['ApproximateNumberOfMessagesNotVisible']}"
      logger.info "  Approximate number of messages delayed: #{attributes['ApproximateNumberOfMessagesDelayed']}"

      attributes
    end

    def shutdown_requested?
      @shutdown_requested
    end

    def request_shutdown
      logger.info 'Shutdown requested manually...'
      @shutdown_requested = true
    end
  end
end
