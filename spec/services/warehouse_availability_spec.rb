require 'rails_helper'

RSpec.describe WarehouseAvailability do
  before do
    allow(Rails).to receive(:env).and_return(ActiveSupport::StringInquirer.new('production'))
    allow(Identity::Hostdata).to receive(:env).and_return('anagucki')
  end

  it 'does not probe production-account environments' do
    allow(Identity::Hostdata).to receive(:env).and_return('prod')
    expect(Open3).not_to receive(:capture3)
    expect(described_class.status).to eq('skip' => false)
  end

  it 'defers confirmed unavailability' do
    allow(Open3).to receive(:capture3).and_return(
      [
        { skip: true,
          cluster_status: 'paused' }.to_json, '', double(success?: true)
      ],
    )
    expect { described_class.check! }.to raise_error(WarehouseAvailability::Deferred, 'paused')
  end

  it 'keeps probe failures actionable' do
    allow(Open3).to receive(:capture3).and_return(['', 'denied', double(success?: false)])
    expect { described_class.check! }.to raise_error(WarehouseAvailability::CheckFailed)
  end

  it 'rejects malformed responses' do
    allow(Open3).to receive(:capture3).and_return(['{}', '', double(success?: true)])
    expect { described_class.check! }.to raise_error(WarehouseAvailability::CheckFailed)
  end

  it 'does not hide SQL syntax failures during a pause' do
    expect(described_class).not_to receive(:check!)
    described_class.check_after_error!(ActiveRecord::StatementInvalid.new('syntax error'))
  end

  it 'rechecks connection failures during execution' do
    expect(described_class).to receive(:check!).and_raise(
      WarehouseAvailability::Deferred,
      'pausing',
    )
    expect do
      described_class.check_after_error!(ActiveRecord::ConnectionNotEstablished.new('closed'))
    end.to raise_error(WarehouseAvailability::Deferred)
  end
end
