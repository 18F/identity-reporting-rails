# frozen_string_literal: true

require 'json'
require 'open3'

# Uses the host probe installed by identity-devops. The probe owns the shared
# cluster-tag/state policy, so Ruby, dbt and ingestion use the same opt-in.
class WarehouseAvailability
  PROBE = '/usr/local/bin/warehouse-availability'
  class Deferred < StandardError; end

  class CheckFailed < StandardError; end

  CONNECTION_MESSAGE = /connection\s(?:refused|reset|timed\sout)|
    server\sclosed.*connection|query\scancel|query\sabort/ix

  def self.status(freshness: false, refresh: false)
    return { 'skip' => false } unless Rails.env.production?
    return { 'skip' => false } if %w[prod staging dm].include?(Identity::Hostdata.env)

    key = "warehouse-availability:#{Identity::Hostdata.env}:#{freshness}"
    Rails.cache.delete(key) if refresh
    Rails.cache.fetch(key, expires_in: 15.seconds) { probe(freshness: freshness) }
  end

  def self.probe(freshness:)
    args = [PROBE]
    args << '--freshness' if freshness
    output, _error, result = Open3.capture3(*args)
    raise CheckFailed, 'Warehouse availability probe failed' unless result.success?
    state = JSON.parse(output)
    unless [true, false].include?(state['skip'])
      raise CheckFailed, 'Invalid warehouse availability response'
    end
    state
  rescue JSON::ParserError, SystemCallError => error
    raise CheckFailed, "Warehouse availability probe failed: #{error.class}"
  end

  def self.check!(freshness: false, refresh: false)
    state = status(freshness: freshness, refresh: refresh)
    raise Deferred, state.fetch('cluster_status', 'recovering') if state['skip']
  end

  def self.connection_failure?(error)
    error.is_a?(ActiveRecord::ConnectionNotEstablished) ||
      error.is_a?(ActiveRecord::ConnectionTimeoutError) ||
      error.is_a?(PG::ConnectionBad) ||
      (error.is_a?(ActiveRecord::StatementInvalid) &&
        error.message.match?(CONNECTION_MESSAGE))
  end

  def self.check_after_error!(error)
    raise error if error.is_a?(Deferred)
    check!(refresh: true) if connection_failure?(error)
  end
end
