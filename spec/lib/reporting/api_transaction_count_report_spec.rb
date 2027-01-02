# frozen_string_literal: true

require 'rails_helper'
require 'reporting/api_transaction_count_report'

RSpec.describe Reporting::ApiTransactionCountReport do
  subject(:report) { described_class.new(time_range: start...start.next_month) }

  let(:start) { Time.utc(2026, 12, 1) }
  let(:counts) { report.as_table.transpose.to_h }

  before { Event.delete_all }

  def log(name, properties = {}, at: start + 3.days)
    Event.create!(
      id: SecureRandom.uuid,
      name:,
      cloudwatch_timestamp: at,
      message: { name:, properties: { event_properties: properties } }.to_json,
    )
  end

  def log_resolution(vendor_name)
    log(
      'IdV: doc auth verify proofing results',
      { proofing_results: { context: { stages: { resolution: { vendor_name: } } } } },
    )
  end

  it 'has the same columns as the sheet, in the same order' do
    expect(report.as_table.first).to eq(
      [
        'Month', 'TrueID', 'True ID Selfie', 'LN PhoneFinder', 'Socure(DocV)',
        'Socure DocV Selfie', 'Socure(KYC) - Shadow', 'Socure(KYC)', 'Instant Verify',
        'Threat Metrix Auth only', 'Threat Metrix IdV', 'LN Emailage',
        'Socure PhoneRisk Shadow Mode', 'Socure Phone Risk Prod', 'GPO', 'AAMVA', 'reCaptcha'
      ],
    )
  end

  it 'is all zeros when nothing was logged' do
    expect(report.as_table.last).to eq(['December 2026', *([0] * 16)])
  end

  it 'counts the whole month and nothing outside it' do
    log('gpo_confirmation_upload', at: start - 1.second)
    log('gpo_confirmation_upload', at: start)
    log('gpo_confirmation_upload', at: start.end_of_month)
    log('gpo_confirmation_upload', at: start.next_month)

    expect(counts['GPO']).to eq(2)
  end

  it 'counts document checks, and those with a selfie' do
    log('IdV: doc auth image upload vendor submitted', { liveness_enabled: true })
    log('IdV: doc auth image upload vendor submitted', { liveness_enabled: false })
    log('idv_socure_verification_data_requested', { liveness_enabled: true })
    log('idv_socure_verification_data_requested', { liveness_enabled: false })
    log('idv_socure_verification_data_requested')

    expect(counts).to include(
      'TrueID' => 2, 'True ID Selfie' => 1, 'Socure(DocV)' => 3, 'Socure DocV Selfie' => 1,
    )
  end

  it 'counts both vendors when a phone check falls back to another' do
    log(
      'IdV: phone confirmation vendor',
      {
        vendor: { vendor_name: 'socure_phonerisk' },
        alternate_result: { vendor: { vendor_name: 'lexisnexis:phone_finder_ddp' } },
      },
    )
    log('IdV: phone confirmation vendor', { vendor: { vendor_name: 'lexisnexis:phone_finder' } })
    log('IdV: phone confirmation vendor', { vendor: { vendor_name: 'socure_phonerisk' } })

    expect(counts).to include('LN PhoneFinder' => 2, 'Socure Phone Risk Prod' => 2)
  end

  it 'counts identity checks by vendor' do
    log_resolution('socure_kyc')
    log_resolution('lexisnexis:instant_verify')
    log_resolution('lexisnexis:instant_verify_ddp')
    log_resolution('aamva:state_id')
    log('idv_socure_shadow_mode_proofing_result')
    log('idv_socure_shadow_mode_phonerisk_result')

    expect(counts).to include(
      'Socure(KYC)' => 1,
      'Instant Verify' => 2,
      'Socure(KYC) - Shadow' => 1,
      'Socure PhoneRisk Shadow Mode' => 1,
    )
  end

  it 'counts ThreatMetrix and Emailage' do
    log('idv_threatmetrix_response_body')
    log('idv_threatmetrix_hybrid_mobile_response_body')
    key = 'emailage.emailriskscore.responsestatus.status'
    log('account_creation_tmx_result', { response_body: { key => 'success' } })
    log('account_creation_tmx_result', { response_body: { key => 'failed' } })
    log('account_creation_tmx_result')

    expect(counts).to include(
      'Threat Metrix Auth only' => 3, 'Threat Metrix IdV' => 2, 'LN Emailage' => 1,
    )
  end

  it 'counts state ID checks made remotely and in person' do
    log('idv_state_id_validation', { vendor_name: 'aamva:state_id' })
    log('idv_state_id_validation', { vendor_name: 'UnsupportedJurisdiction' })
    [true, false].each do |should_proof_state_id|
      log(
        'IdV: doc auth verify proofing results',
        {
          proofing_results: {
            context: {
              should_proof_state_id:,
              stages: { state_id: { vendor_name: 'aamva:state_id' } },
            },
          },
        },
      )
    end

    expect(counts['AAMVA']).to eq(2)
  end

  it 'counts sign-ins that ran reCAPTCHA' do
    log('Email and Password Authentication', { captcha_validation_performed: true })
    log('Email and Password Authentication', { captcha_validation_performed: false })

    expect(counts['reCaptcha']).to eq(1)
  end

  context 'on Redshift' do
    it 'reads the log message as SUPER' do
      connection = report.send(:connection)
      allow(connection).to receive(:adapter_name).and_return('Redshift')

      expect(report.query).to include(
        'message.properties.event_properties.liveness_enabled = TRUE',
        %(response_body."emailage.emailriskscore.responsestatus.status" = 'success'),
      )
      expect(report.query).not_to include('jsonb')
    end
  end
end
