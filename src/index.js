'use strict';

const curlRange = require('./curl-range');
const verify = require('./verify');
const repair = require('./repair');

module.exports = {
  ...curlRange,
  ...verify,
  ...repair
};
