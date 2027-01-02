# frozen_string_literal: true

require 'reporting/json_path_helper'

module Reporting
  # Counts the calls made to each outside service in a period.
  #
  # Every count is worked out in one pass over logs.events. The column names and their order match
  # the sheet these numbers go in, so a row can be pasted into it as is.
  class ApiTransactionCountReport
    include Reporting::JsonPathHelper

    module Events
      ACCOUNT_CREATION_THREATMETRIX = 'account_creation_tmx_result'
      GPO_UPLOAD = 'gpo_confirmation_upload'
      IDV_THREATMETRIX = 'idv_threatmetrix_response_body'
      IDV_THREATMETRIX_HYBRID = 'idv_threatmetrix_hybrid_mobile_response_body'
      PHONE_VENDOR = 'IdV: phone confirmation vendor'
      SIGN_IN = 'Email and Password Authentication'
      SOCURE_DOCV = 'idv_socure_verification_data_requested'
      SOCURE_KYC_SHADOW = 'idv_socure_shadow_mode_proofing_result'
      SOCURE_PHONERISK_SHADOW = 'idv_socure_shadow_mode_phonerisk_result'
      STATE_ID = 'idv_state_id_validation'
      TRUE_ID = 'IdV: doc auth image upload vendor submitted'
      VERIFY_RESULTS = 'IdV: doc auth verify proofing results'

      def self.all_events
        constants.map { |constant| const_get(constant) }
      end
    end

    LEXISNEXIS_PHONE_FINDER = %w[lexisnexis:phone_finder lexisnexis:phone_finder_ddp].freeze
    SOCURE_PHONERISK = %w[socure_phonerisk].freeze

    attr_reader :time_range

    # @param [Range<Time>] time_range
    def initialize(time_range:)
      @time_range = time_range
    end

    # @return [Array<Array>] a header row and one row of counts
    def as_table
      [
        ['Month', *columns.keys],
        [time_range.begin.strftime('%B %Y'), *counts],
      ]
    end

    def query
      selects = columns.values.each_with_index.map do |sql, index|
        "COALESCE(SUM(#{sql}), 0) AS count_#{index}"
      end

      <<~SQL
        SELECT
          #{selects.join(",\n  ")}
        FROM logs.events
        WHERE cloudwatch_timestamp >= #{connection.quote(format_time(time_range.begin))}
          AND cloudwatch_timestamp < #{connection.quote(format_time(time_range.end))}
          AND name IN (#{quoted(Events.all_events)})
      SQL
    end

    private

    def counts
      row = connection.select_all(query).to_a.first
      columns.keys.each_index.map { |index| row["count_#{index}"].to_i }
    end

    def columns
      @columns ||= {
        'TrueID' => event(Events::TRUE_ID),
        'True ID Selfie' => event(Events::TRUE_ID, liveness_enabled),
        'LN PhoneFinder' => phone_vendor(LEXISNEXIS_PHONE_FINDER),
        'Socure(DocV)' => event(Events::SOCURE_DOCV),
        'Socure DocV Selfie' => event(Events::SOCURE_DOCV, liveness_enabled),
        'Socure(KYC) - Shadow' => event(Events::SOCURE_KYC_SHADOW),
        'Socure(KYC)' => event(Events::VERIFY_RESULTS, "#{resolution_vendor} = 'socure_kyc'"),
        'Instant Verify' => event(
          Events::VERIFY_RESULTS, "#{resolution_vendor} LIKE '%lexisnexis:instant_verify%'"
        ),
        'Threat Metrix Auth only' => event(Events::ACCOUNT_CREATION_THREATMETRIX),
        'Threat Metrix IdV' => one_if(
          "name IN (#{quoted([Events::IDV_THREATMETRIX, Events::IDV_THREATMETRIX_HYBRID])})",
        ),
        'LN Emailage' => event(
          Events::ACCOUNT_CREATION_THREATMETRIX, "#{emailage_status} = 'success'"
        ),
        'Socure PhoneRisk Shadow Mode' => event(Events::SOCURE_PHONERISK_SHADOW),
        'Socure Phone Risk Prod' => phone_vendor(SOCURE_PHONERISK),
        'GPO' => event(Events::GPO_UPLOAD),
        'AAMVA' => aamva,
        'reCaptcha' => event(
          Events::SIGN_IN, "#{property('captcha_validation_performed', type: 'BOOLEAN')} = TRUE"
        ),
      }
    end

    def event(name, condition = nil)
      one_if(["name = #{connection.quote(name)}", condition].compact.join(' AND '))
    end

    def one_if(condition)
      "CASE WHEN #{condition} THEN 1 ELSE 0 END"
    end

    # One phone check can call two vendors: the first, and another if the first doesn't pass.
    def phone_vendor(vendors)
      %w[vendor.vendor_name alternate_result.vendor.vendor_name].map do |path|
        matches = vendors.map { |vendor| "#{property(path)} = #{connection.quote(vendor)}" }
        event(Events::PHONE_VENDOR, "(#{matches.join(' OR ')})")
      end.join(' + ')
    end

    # Remote proofing logs the state check as its own event. In-person proofing logs it as a stage
    # of the combined results.
    def aamva
      context = 'proofing_results.context'
      in_person = [
        "name = #{connection.quote(Events::VERIFY_RESULTS)}",
        "#{property("#{context}.should_proof_state_id", type: 'BOOLEAN')} = TRUE",
        "#{property("#{context}.stages.state_id.vendor_name")} = 'aamva:state_id'",
      ].join(' AND ')
      remote = [
        "name = #{connection.quote(Events::STATE_ID)}",
        "#{property('vendor_name')} = 'aamva:state_id'",
      ].join(' AND ')

      one_if("(#{in_person}) OR (#{remote})")
    end

    def liveness_enabled
      "#{property('liveness_enabled', type: 'BOOLEAN')} = TRUE"
    end

    def resolution_vendor
      property('proofing_results.context.stages.resolution.vendor_name')
    end

    # This key has dots in its name, so it can't go through extract_json_path, which splits on them.
    def emailage_status
      key = 'emailage.emailriskscore.responsestatus.status'
      if connection.adapter_name.downcase.include?('redshift')
        %(#{property('response_body')}."#{key}")
      else
        "(#{property('response_body', type: 'JSONB')}->>#{connection.quote(key)})"
      end
    end

    def property(path, type: 'VARCHAR')
      extract_json_path('message', "properties.event_properties.#{path}", type:)
    end

    def quoted(values)
      values.map { |value| connection.quote(value) }.join(', ')
    end

    def format_time(time)
      time.utc.strftime('%Y-%m-%d %H:%M:%S')
    end
  end
end
