require 'rails_helper'
require 'idp_zero_etl_binding_view_sync'

RSpec.describe 'config/idp_zero_etl_column_config.yaml' do
  # Columns that identity-idp marks with comment "sensitive=true" in db/schema.rb
  sensitive_columns = {
    'account_recovery_requests' => %w[token_fingerprint],
    'document_artifacts' => %w[encrypted_encryption_key],
    'document_metadata' => %w[encrypted_document_data],
    'in_person_enrollments' => %w[selected_location_details],
    'notification_phone_configurations' => %w[encrypted_phone],
    'site_keys' => %w[encrypted_private_key],
  }

  let(:connection) { instance_double(ActiveRecord::ConnectionAdapters::AbstractAdapter) }
  let(:source_rows) do
    sensitive_columns.flat_map do |table_name, columns|
      (['id'] + columns).map do |column_name|
        { 'table_name' => table_name, 'column_name' => column_name }
      end
    end
  end

  before do
    allow(DataWarehouseApplicationRecord).to receive(:connection).and_return(connection)
    allow(DataWarehouseApplicationRecord).to receive(:sanitize_sql) { |arg| arg.first }
    allow(connection).to receive(:execute)
    allow(connection).to receive(:exec_query) do |sql|
      sql.include?('information_schema.views') ? [] : source_rows
    end
  end

  sensitive_columns.each do |table_name, columns|
    it "leaves #{columns.join(', ')} out of the idp_core.#{table_name} view" do
      IdpZeroEtlBindingViewSync.new.sync

      expect(connection).to have_received(:execute).with(
        a_string_matching(/VIEW "idp_core"\."#{table_name}" AS\s+SELECT "id"\s+FROM/),
      )
    end
  end
end
