# frozen_string_literal: true

class WarehouseJob < ApplicationJob
  around_perform :with_warehouse_availability

  private

  def with_warehouse_availability
    WarehouseAvailability.check!(freshness: is_a?(DataFreshnessJob))
    yield
  rescue WarehouseAvailability::Deferred => error
    log_warehouse_skip(error)
  rescue StandardError => error
    begin
      WarehouseAvailability.check_after_error!(error)
    rescue WarehouseAvailability::Deferred => deferred
      return log_warehouse_skip(deferred)
    end
    raise
  end

  def log_warehouse_skip(error)
    IdentityJobLogSubscriber.new.logger.info(
      {
        name: self.class.name,
        outcome: 'skipped',
        reason: 'warehouse_unavailable',
        cluster_status: error.message,
      }.to_json,
    )
  end
end
