class CreateIdpCoreTestTables < ActiveRecord::Migration[8.1]
  TABLES = %w[
    users
    profiles
    service_providers
    agencies
    partner_accounts
    partner_account_statuses
    iaa_gtcs
    iaa_orders
    integrations
    integration_usages
    sp_upgraded_biometric_profiles
  ].freeze

  def up
    execute 'CREATE SCHEMA IF NOT EXISTS idp_core'

    TABLES.each do |table|
      execute <<~SQL
        CREATE TABLE idp_core.#{table}
        (LIKE idp.#{table} INCLUDING ALL)
      SQL
    end
  end

  def down
    TABLES.reverse_each do |table|
      drop_table "idp_core.#{table}"
    end
  end
end
