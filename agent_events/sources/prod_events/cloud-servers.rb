# app: betterstack
# help: each Cloud server an organization outside Better Stack creates (its first one says so)
#
# A row per server created in the last day by an organization with no @betterstack.com member and not
# in Cloud's internal list. Two places, merged by server id:
# - Payment::CloudPurchase: a first-server checkout the dashboard reported created (seconds after it).
# - The billing usages table (what Cloud pushes, every few minutes per organization):
#   every other server, e.g. an organization's second, or one from an organization that had early access.
INTERNAL = [58495, 254872, 332, 394698] # Cloud's UtilizationReport::INTERNAL_ORGANIZATION_IDS
OTHER_STAFF = [243522] # staff without a @betterstack.com e-mail (Veronika's)
since = 26.hours.ago.utc

servers = {} # id => {org:, created:, type:, zone:, name:, via:}
scope = "date >= today() - 1 AND source_application = 'cloud' AND draft = 0"
Payment::UsageClient.post_json(<<~SQL, timeout: 50).each do |r|
  SELECT organization_id AS org, item_id,
         anyIf(value, dimension = 'created_at') AS created, anyIf(value, dimension = 'server_type') AS type,
         anyIf(value, dimension = 'zone') AS zone, anyIf(value, dimension = 'family') AS family,
         anyIf(value, dimension = 'name') AS name
  FROM usages
  WHERE #{scope} AND item_type = 'CloudServer'
    AND (organization_id, date, batch_id) IN (
      SELECT organization_id, date, argMax(batch_id, (inserted_at, toString(batch_id))) FROM usages
      WHERE #{scope} GROUP BY organization_id, date)
  GROUP BY organization_id, item_id
  HAVING created >= '#{since.iso8601}'
SQL
  id = r['item_id'].to_s.split('@').first
  servers[id] ||= { org: r['org'].to_i, created: r['created'], type: [r['family'], r['type']].reject(&:blank?).join(' '),
                    zone: r['zone'], name: r['name'], via: 'usage' }
end
Payment::CloudPurchase.where(state: %w[created bound]).where(reported_at: since..).find_each do |p|
  kinds = p.items.to_h { [_1['key'], _1['item_type']] }
  (p.resources || []).each do |res|
    next unless kinds[res['key']].to_s.end_with?('Server')
    (servers[res['id']] ||= { org: p.organization_id, created: res['created_at'], zone: res['zone'],
                              type: kinds[res['key']].delete_prefix('Cloud') })[:purchase] = p.url
  end
end

orgs = servers.values.map { _1[:org] }.uniq
staff = INTERNAL + OTHER_STAFF +
        User.joins(:organizations).where(organizations: { id: orgs }).where("users.email ILIKE '%@betterstack.com'").distinct.pluck('organizations.id')
outside = servers.reject { |_, s| staff.include?(s[:org]) }
names = Organization.where(id: outside.values.map { _1[:org] }).pluck(:id, :name).to_h { [_1, _2.to_s.squish] }
# An organization's first server: none created before it, in all of Cloud's billing history.
firsts = outside.empty? ? {} : Payment::UsageClient.post_json(<<~SQL, timeout: 50).to_h { [_1['org'].to_i, _1['first']] }
  SELECT organization_id AS org, min(value) AS first FROM usages
  WHERE source_application = 'cloud' AND item_type = 'CloudServer' AND dimension = 'created_at'
    AND organization_id IN (#{outside.values.map { _1[:org] }.uniq.join(',')})
  GROUP BY organization_id
SQL

outside.map do |id, s|
  first = firsts[s[:org]].nil? || firsts[s[:org]] >= s[:created].to_s
  label = "org #{s[:org]} (#{names[s[:org]]})"
  { key: id, at: s[:created], org: s[:org],
    summary: "#{first ? 'First Cloud server' : 'Cloud server'} created by #{label}: #{[s[:type], s[:zone]].reject(&:blank?).join(', ')}",
    body: ["server #{id}#{" (#{s[:name]})" if s[:name].present?}", "created #{s[:created]}",
           ("first-server checkout #{s[:purchase]}" if s[:purchase])].compact.join("\n"),
    url: "https://betterstack.com/admin/organizations/#{s[:org]}", first: first }
end
