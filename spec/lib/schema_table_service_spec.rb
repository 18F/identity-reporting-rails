require 'rails_helper'
require 'schema_table_service'

RSpec.describe SchemaTableService do
  let!(:schema_table_service) { SchemaTableService.new }

  describe 'get schema table details from DB' do
    context 'when schema and table exists' do
      it 'validate results from DB' do
        schema_table_hash = SchemaTableService.generate_schema_table_hash
        expect(schema_table_hash).not_to be_empty
        expect(schema_table_hash.keys).to include('logs')
        expect(schema_table_hash.keys).to include('idp')
        schema_table_hash.each do |schema_name, tables|
          expect(tables).to be_a(Array)
          if schema_name == 'logs'
            expect(tables).to include('events')
            expect(tables).to include('production')
            expect(tables).to include('unextracted_events')
            expect(tables).to include('unextracted_production')
          elsif schema_name == 'idp'
            expect(tables).to include('articles')
          end
        end
      end
    end
    context 'when a table is excluded from recurring checks' do
      it 'omits logs.historical_events but keeps the live logs tables' do
        DataWarehouseApplicationRecord.connection.execute(
          'CREATE TABLE logs.historical_events (LIKE logs.events)',
        )
        tables = SchemaTableService.generate_schema_table_hash['logs']

        expect(tables).not_to include('historical_events')
        expect(tables).to include('events', 'production', 'unextracted_events')
      end

      it 'only excludes the table in the logs schema' do
        DataWarehouseApplicationRecord.connection.execute(
          'CREATE TABLE idp.historical_events (id integer)',
        )

        expect(SchemaTableService.fetch_tables_for_schema('idp')).to include('historical_events')
      end
    end
    context 'when schema exists but no tables' do
      let!(:schema_name) { { 'logs' => [], 'idp' => [] } }

      it 'Validate empty set of tables' do
        schema_table_hash = SchemaTableService.fetch_tables_for_schema(schema_name)
        schema_table_hash.each do |schema_name, tables|
          expect(tables).to be_a(Array)
          if schema_name == 'logs' || schema_name == 'idp'
            expect(tables).to be nil
          end
        end
      end
    end
    context 'when invalid schema ignore tables' do
      let!(:schema_name) { { 'invalid' => ['events', 'production'], 'incorrect' => ['articles'] } }

      it 'Validate empty set of schema' do
        schema_table_hash = SchemaTableService.fetch_tables_for_schema(schema_name)
        schema_table_hash.each do |schema_name, tables|
          expect(schema_name).to be nil
          expect(tables).to be nil
        end
      end
    end
  end
end
