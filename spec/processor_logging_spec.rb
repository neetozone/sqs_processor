require 'spec_helper'
require 'stringio'

RSpec.describe SQSProcessor::Processor do
  let(:secret) { 'sk_live_not_a_real_secret_123' }
  let(:log) { StringIO.new }
  let(:processor_class) do
    Class.new(described_class) do
      def handle_message(_body)
        true
      end
    end
  end
  let(:processor) do
    processor_class.new(
      queue_url: 'https://sqs.us-east-1.amazonaws.com/123456789012/data-sync-queue',
      aws_access_key_id: 'test',
      aws_secret_access_key: 'test',
      logger: Logger.new(log)
    )
  end
  let(:message_class) { Struct.new(:message_id, :body, :receipt_handle, keyword_init: true) }

  before { allow(processor.sqs_client).to receive(:delete_message) }

  it 'does not log the message body' do
    body = { 'event_type' => 'organization.updated', 'organization' => { 'api_key' => secret } }.to_json
    processor.process_single_message(message_class.new(message_id: 'msg-1', body: body, receipt_handle: 'rh'))

    expect(log.string).not_to include(secret)
    expect(log.string).not_to include('api_key')
    expect(log.string).to include('message_id=msg-1')
    expect(log.string).to include('queue=data-sync-queue')
    expect(log.string).to include("body_bytes=#{body.bytesize}")
    expect(log.string).to include('event_type=organization.updated')
  end

  it 'does not log the body when it is not valid JSON' do
    body = "{\"api_key\": \"#{secret}\""
    processor.process_single_message(message_class.new(message_id: 'msg-2', body: body, receipt_handle: 'rh'))

    expect(log.string).not_to include(secret)
    expect(log.string).to include('Failed to parse message body as JSON (JSON::ParserError)')
    expect(log.string).to include('message_id=msg-2')
  end

  it 'does not log handler error messages that quote the body' do
    failing_class = Class.new(described_class) do
      def handle_message(body)
        raise KeyError, "key not found in #{body.inspect}"
      end
    end
    failing = failing_class.new(
      queue_url: 'https://sqs.us-east-1.amazonaws.com/123456789012/data-sync-queue',
      aws_access_key_id: 'test',
      aws_secret_access_key: 'test',
      logger: Logger.new(log)
    )
    body = { 'api_key' => secret }.to_json
    failing.process_single_message(message_class.new(message_id: 'msg-4', body: body, receipt_handle: 'rh'))

    expect(log.string).not_to include(secret)
    expect(log.string).to include('Error processing message (KeyError)')
    expect(log.string).to include('message_id=msg-4')
  end

  it 'skips event types that do not look like identifiers' do
    body = { 'type' => "user #{secret} with spaces" }.to_json
    processor.process_single_message(message_class.new(message_id: 'msg-3', body: body, receipt_handle: 'rh'))

    expect(log.string).not_to include(secret)
    expect(log.string).not_to include('event_type=')
  end
end
