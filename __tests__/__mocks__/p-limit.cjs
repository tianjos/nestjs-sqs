/* global jest, module */
'use strict';

const pLimit = jest.fn().mockImplementation((concurrency) => {
  let active = 0;
  const queue = [];

  const tryNext = () => {
    if (active < concurrency && queue.length > 0) {
      queue.shift()();
    }
  };

  return (fn) =>
    new Promise((resolve, reject) => {
      const run = () => {
        active++;
        Promise.resolve(fn()).then(
          (value) => {
            active--;
            tryNext();
            resolve(value);
          },
          (error) => {
            active--;
            tryNext();
            reject(error);
          },
        );
      };

      if (active < concurrency) {
        run();
      } else {
        queue.push(run);
      }
    });
});

module.exports = { __esModule: true, default: pLimit };
