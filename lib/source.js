'use strict';

// A "from" selector ('config' | 'msg' | 'topic' | 'payload') picks where a
// node field comes from. names says which config property / msg property(ies)
// to read: pick('msg', msg, config, { config: 'key', msg: 'key' }).
// msg may be an array of names; the first non-null one wins.
function pick(from, msg, cfg, names) {
  if (from === 'config') return cfg[names.config];
  if (from === 'topic') return msg.topic;
  if (from === 'payload') return msg.payload;
  if (from === 'msg') {
    return []
      .concat(names.msg ?? names.config)
      .map(n => msg[n])
      .find(v => v != null);
  }
  return undefined;
}

module.exports = { pick };
