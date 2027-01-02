# frozen_string_literal: true

require 'rails_helper'

RSpec.describe RedshiftMasking::SqlExecutor do
  subject(:executor) { described_class.new(nil) }

  let(:connection) { DataWarehouseApplicationRecord.connection }
  let(:executed_sql) { [] }
  let(:drift) { { missing: [policy('alice'), policy('bob')], extra: [], mismatched: [] } }

  def policy(grantee)
    RedshiftMasking::PolicyAttachment.new(
      policy_name: 'mask_users_email',
      schema: 'idp',
      table: 'users',
      column: 'email',
      grantee: grantee,
      priority: 100,
    )
  end

  describe '#apply_corrections' do
    it 'applies every correction' do
      allow(connection).to receive(:execute) { |sql| executed_sql << sql }

      executor.apply_corrections(drift)

      expect(executed_sql).to match([include('"alice"'), include('"bob"')])
    end

    it 'tries every correction, then raises when one fails' do
      allow(connection).to receive(:execute) do |sql|
        executed_sql << sql
        raise ActiveRecord::StatementInvalid, 'policy is missing' if sql.include?('alice')
      end

      expect { executor.apply_corrections(drift) }.to raise_error(
        described_class::CorrectionError, /1 masking policy.*alice: policy is missing/m
      )
      expect(executed_sql.size).to eq(2)
    end
  end
end
