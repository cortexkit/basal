// The codemode environment has only catalog tools, console output and the
// sleep and waitFor pauses. Native entry points and pending promises stay
// private to this activation's closure.
(function (native, names) {
  'use strict';
  const issueTool = native.issueTool;
  const issuePrimitive = native.issuePrimitive;
  const emitConsole = native.console;
  const G = globalThis;
  const define = Object.defineProperty;
  const descriptor = Object.getOwnPropertyDescriptor;
  const prototypeOf = Object.getPrototypeOf;
  const apply = Reflect.apply;
  const construct = Reflect.construct;
  const ownKeys = Reflect.ownKeys;
  const parse = JSON.parse;
  const stringify = JSON.stringify;
  const StringCtor = String;
  const NumberCtor = Number;
  const isInteger = Number.isInteger;
  const mathMax = Math.max;
  const mathMin = Math.min;
  const ErrorCtor = Error;
  const TypeErrorCtor = TypeError;
  const RangeErrorCtor = RangeError;
  const PromiseCtor = Promise;
  const then = Promise.prototype.then;
  const MapCtor = Map;
  const SetCtor = Set;
  const mapGet = Map.prototype.get;
  const mapSet = Map.prototype.set;
  const mapDelete = Map.prototype.delete;
  const WeakMapCtor = WeakMap;
  const weakGet = WeakMap.prototype.get;
  const weakSet = WeakMap.prototype.set;
  const arrayPush = Array.prototype.push;
  const NativeDate = Date;
  const nativeNow = Date.now;
  const dateUTC = Date.UTC;
  const dateParse = Date.parse;
  const dateProto = Date.prototype;
  const dateGetTime = Date.prototype.getTime;
  const dateToISOString = Date.prototype.toISOString;
  const regexpTest = RegExp.prototype.test;
  const stringToLowerCase = String.prototype.toLowerCase;
  const stringEndsWith = String.prototype.endsWith;

  // QuickJS stores Error.prepareStackTrace and Error.stackTraceLimit in context
  // state. Rust installed a stack-budget observer before evaluating this file.
  // Hiding both setters prevents its replacement and keeps CallSites that could
  // expose private bridge functions out of the script's reach.
  for (const key of ['prepareStackTrace', 'stackTraceLimit']) {
    define(ErrorCtor, key, { value: undefined, writable: false, enumerable: false, configurable: false });
  }

  const pending = new MapCtor();
  const hostRejections = new WeakMapCtor();
  function register(position, tool, resultOnly) {
    let entry;
    const promise = new PromiseCtor((resolve, reject) => { entry = { resolve, reject, tool, resultOnly }; });
    apply(mapSet, pending, [position, entry]);
    return promise;
  }
  function hostError(data, position, tool) {
    const error = new ErrorCtor(data !== null && typeof data === 'object' && typeof data.message === 'string'
      ? data.message : 'tool call rejected');
    define(error, 'name', { value: 'HostError', writable: true, configurable: true });
    define(error, 'data', { value: data, writable: true, enumerable: true, configurable: true });
    for (const key of ['code', 'outcome', 'detail']) {
      define(error, key, { value: data !== null && typeof data === 'object' ? data[key] : undefined,
        writable: true, enumerable: true, configurable: true });
    }
    define(error, 'tool', { value: tool, writable: true, enumerable: true, configurable: true });
    apply(weakSet, hostRejections, [error, position]);
    return error;
  }
  function deliver(position, fulfilled, text) {
    const entry = apply(mapGet, pending, [position]);
    if (entry === undefined) return 2;
    apply(mapDelete, pending, [position]);
    let value;
    try { value = parse(text); } catch (_) { return 1; }
    if (fulfilled) {
      // Named ability calls return the successful payload, not the enclosing
      // ability_use metadata. Rejections keep the original HostError path.
      if (entry.resultOnly) {
        value = value !== null && typeof value === 'object' ? descriptor(value, 'result')?.value : undefined;
      }
      entry.resolve(value);
    } else entry.reject(hostError(value, position, entry.tool));
    return 0;
  }

  // Native clock and random sources stay inside the worker. Date strings accept
  // ISO dates alone (UTC) or ISO date-times with Z or an explicit offset. Numeric
  // component construction also uses UTC, never the worker's local time zone.
  const ISO_DATE = /^(?:\d{4}|[+-]\d{6})-\d{2}-\d{2}(?:T\d{2}:\d{2}(?::\d{2}(?:\.\d{1,9})?)?(?:Z|[+-]\d{2}:\d{2}))?$/;
  function parseIso(text) {
    return apply(regexpTest, ISO_DATE, [text]) ? dateParse(text) : NaN;
  }
  function timeFrom(args) {
    if (args.length === 0) return nativeNow();
    if (args.length > 1) return apply(dateUTC, undefined, args);
    const value = args[0];
    if (typeof value === 'number') return value;
    if (typeof value === 'string') {
      const time = parseIso(value);
      if (time !== time) throw new RangeErrorCtor('Date strings must be ISO 8601 with Z or an explicit offset, or a date alone');
      return time;
    }
    if (value !== null && typeof value === 'object') {
      try { return apply(dateGetTime, value, []); } catch (_) { }
    }
    if (value === null || value === undefined || typeof value === 'boolean') return NumberCtor(value);
    throw new TypeErrorCtor('Date takes a number, an ISO 8601 string with an explicit offset, or a Date');
  }
  function RunDate(...args) {
    if (new.target === undefined) return apply(dateToISOString, new NativeDate(nativeNow()), []);
    return construct(NativeDate, [timeFrom(args)], new.target);
  }
  define(RunDate, 'name', { value: 'Date' });
  define(RunDate, 'length', { value: 7 });
  define(RunDate, 'prototype', { value: dateProto, writable: false });
  define(RunDate, 'now', { value: nativeNow, writable: true, configurable: true });
  define(RunDate, 'UTC', { value: dateUTC, writable: true, configurable: true });
  define(RunDate, 'parse', { value: function parse(text) { return parseIso(StringCtor(text)); }, writable: true, configurable: true });
  define(dateProto, 'constructor', { value: RunDate, writable: true, configurable: true });
  define(G, 'Date', { value: RunDate, writable: true, configurable: true });
  function remove(object, key) {
    if (descriptor(object, key) !== undefined) {
      define(object, key, { value: undefined, writable: false, enumerable: false, configurable: false });
    }
  }
  const LOCAL_TIME = [
    'getDate', 'getDay', 'getFullYear', 'getHours', 'getMilliseconds', 'getMinutes', 'getMonth',
    'getSeconds', 'getYear', 'getTimezoneOffset', 'setDate', 'setFullYear', 'setHours',
    'setMilliseconds', 'setMinutes', 'setMonth', 'setSeconds', 'setYear', 'toDateString',
    'toTimeString', 'toString', 'toLocaleString', 'toLocaleDateString', 'toLocaleTimeString',
  ];
  for (const key of LOCAL_TIME) remove(dateProto, key);
  const TypedArrayProto = prototypeOf(Int8Array.prototype);
  for (const proto of [Object.prototype, Number.prototype, BigInt.prototype, String.prototype, Array.prototype, TypedArrayProto]) {
    for (const key of ownKeys(proto)) {
      if (typeof key === 'string' && (key.startsWith('toLocale') || key === 'localeCompare')) remove(proto, key);
    }
  }
  for (const fn of [function () {}, async function () {}, function* () {}, async function* () {}]) {
    define(prototypeOf(fn), 'constructor', { value: undefined, writable: false, configurable: false });
  }
  const REMOVED_GLOBALS = [
    'eval', 'Function', 'WeakRef', 'FinalizationRegistry', 'Atomics', 'SharedArrayBuffer',
    'Intl', 'performance', 'setTimeout', 'setInterval', 'clearTimeout', 'clearInterval',
    'setImmediate', 'clearImmediate', 'queueMicrotask', 'gc', 'os', 'std', 'navigator',
    'WebAssembly', 'print', 'console', 'scriptArgs', 'bjson', 'structuredClone',
  ];
  for (const key of REMOVED_GLOBALS) {
    if (!delete G[key]) throw new TypeErrorCtor('lockdown could not remove global ' + key);
  }

  const catalog = Object.create(null);
  const namespaces = Object.create(null);
  function exposeTool(target, key, name, resultOnly) {
    define(target, key, { value: async function (input) {
      const text = stringify(input === undefined ? null : input);
      return register(issueTool(name, text === undefined ? 'null' : text), name, resultOnly);
    }, enumerable: true });
  }
  for (const name of names) {
    const dot = name.indexOf('.');
    if (dot === -1) exposeTool(catalog, name, name, false);
    else {
      const namespace = name.slice(0, dot);
      const action = name.slice(dot + 1);
      const target = namespaces[namespace] ?? (namespaces[namespace] = Object.create(null));
      if (action !== '') exposeTool(target, action, name, true);
    }
  }
  // A program that names a tool outside this run's catalog gets an error
  // naming that tool and listing the ones it can call, instead of the bare
  // "not a function" from calling undefined. The listing is built now, before
  // any program code can replace Array methods.
  const namespaceNames = Object.keys(namespaces);
  const labels = [...Object.keys(catalog), ...namespaceNames].sort().map(name => {
    if (namespaces[name] === undefined) return name;
    const actions = Object.keys(namespaces[name]).sort();
    return name + ' (' + (actions.length === 0 ? 'no actions' : actions.join(', ')) + ')';
  });
  const available = labels.length === 0
    ? ' No tools are available in this run.'
    : ' Available tools: ' + labels.join(', ') + ' (' + labels.length + ').';
  // Hosts show renamed tools (for example aft_inspect or mcp_Flow) while a
  // program must call the catalog name. The lowercase forms are precomputed
  // here, before program code can replace String methods; the trap below uses
  // only the captured methods through Reflect.apply. Only top-level tools are
  // suggested, never namespace names.
  const topToolNames = Object.keys(catalog);
  const lowerToolNames = [];
  for (const name of topToolNames) apply(arrayPush, lowerToolNames, [apply(stringToLowerCase, name, [])]);
  const hasOwn = Object.prototype.hasOwnProperty;
  const reflectGet = Reflect.get;
  const ProxyCtor = Proxy;
  // The handler has no prototype, so no trap can be inherited from a shared
  // prototype. Only `get` is trapped; every other operation reaches the frozen
  // catalog unchanged, so keys, `in`, descriptors and the refusal of writes
  // and redefinitions behave exactly as on the catalog itself. The catalog
  // and this handler are reachable only from this closure.
  function catalogProxy(object, prefix, hint) {
    const handler = Object.create(null);
    handler.get = function (target, key, receiver) {
      if (typeof key !== 'string' || apply(hasOwn, target, [key])) return reflectGet(target, key, receiver);
      // Await, JSON.stringify and inspection probe these names (and symbols).
      if (key === 'then' || key === 'toJSON') return undefined;
      const lowerKey = apply(stringToLowerCase, key, []);
      let match = null;
      let matches = 0;
      // A namespace miss gets no suggestion: the top-level names don't apply there.
      for (let i = 0; prefix === 'tools.' && i < lowerToolNames.length; i++) {
        const lowerName = lowerToolNames[i];
        if (lowerKey === lowerName || apply(stringEndsWith, lowerKey, ['_' + lowerName])) {
          matches++;
          if (matches > 1) break;
          match = topToolNames[i];
        }
      }
      const suggestion = matches === 1
        ? ' Did you mean tools.' + match + '? In programs a tool is called by its catalog name, not the name your host shows.'
        : '';
      throw new TypeErrorCtor(prefix + key + ' is not available in this codemode run.' + suggestion + available + hint);
    };
    return new ProxyCtor(Object.freeze(object), Object.freeze(handler));
  }
  for (const namespace of namespaceNames) {
    define(catalog, namespace, { value: catalogProxy(namespaces[namespace], 'tools.' + namespace + '.', ''), enumerable: true });
  }
  const tools = catalogProxy(catalog, 'tools.',
    ' Not every tool is available inside programs; call a missing one directly, outside the program.' +
    ' To wait inside a program, use waitFor or sleep.');
  define(G, 'tools', { value: tools, writable: false, configurable: false });
  const console = Object.create(null);
  define(console, 'log', { value: function log(...args) {
    const parts = [];
    for (const arg of args) {
      let text = arg;
      if (typeof arg !== 'string') {
        try { text = stringify(arg); } catch (_) { text = undefined; }
        if (text === undefined) text = StringCtor(arg);
      }
      apply(arrayPush, parts, [text]);
    }
    emitConsole(parts.join(' ') + '\n');
  }, enumerable: true });
  define(G, 'console', { value: console, writable: false, configurable: false });

  // Pauses. The worker has no timers, so `sleep` asks the parent, which
  // delivers null once the time has passed on the run's wall clock. A sleep
  // uses neither the JavaScript CPU budget nor the tool-call budget.
  const SLEEP_PRIMITIVE = 27; // Primitive::Sleep's wire code in basal-proto.
  const MAX_SLEEP_MS = 10000;
  const MAX_WAIT_MS = 30000;
  const MIN_INTERVAL_MS = 250;
  function pause(ms) {
    return register(issuePrimitive(SLEEP_PRIMITIVE, StringCtor(ms)), 'sleep');
  }
  define(G, 'sleep', { value: async function sleep(ms) {
    if (!isInteger(ms) || ms < 0 || ms > MAX_SLEEP_MS) {
      throw new RangeErrorCtor('sleep(ms) takes an integer from 0 to ' + MAX_SLEEP_MS + ' milliseconds');
    }
    await pause(ms);
  }, writable: false, configurable: false });
  function waitTimeout(timeout, attempts) {
    const error = new ErrorCtor('waitFor gave up after ' + timeout + ' ms and ' + attempts +
      (attempts === 1 ? ' attempt' : ' attempts'));
    define(error, 'code', { value: 'wait_timeout', writable: true, enumerable: true, configurable: true });
    return error;
  }
  // Calls `condition` until it returns a truthy value, sleeping up to
  // `interval` ms between attempts (never past the timeout). When an attempt
  // returns a falsy value after `timeout` ms have passed, it gives up. Elapsed
  // time is the larger of the worker clock's reading and the total time
  // slept, so the deadline holds even when a test parent completes sleeps at
  // once.
  define(G, 'waitFor', { value: async function waitFor(condition, options) {
    if (typeof condition !== 'function') throw new TypeErrorCtor('waitFor(condition) takes a function');
    let timeout = MAX_WAIT_MS;
    let interval = 500;
    if (options !== undefined && options !== null) {
      if (options.timeout !== undefined) timeout = options.timeout;
      if (options.interval !== undefined) interval = options.interval;
    }
    if (!isInteger(timeout) || timeout < 0 || timeout > MAX_WAIT_MS) {
      throw new RangeErrorCtor('waitFor timeout must be an integer from 0 to ' + MAX_WAIT_MS + ' milliseconds');
    }
    if (!isInteger(interval) || interval < 0) {
      throw new RangeErrorCtor('waitFor interval must be a non-negative integer of milliseconds');
    }
    interval = mathMax(interval, MIN_INTERVAL_MS);
    const start = nativeNow();
    let slept = 0;
    let attempts = 0;
    for (;;) {
      attempts++;
      const value = await condition();
      if (value) return value;
      const remaining = timeout - mathMax(nativeNow() - start, slept);
      if (remaining <= 0) throw waitTimeout(timeout, attempts);
      let step = mathMin(interval, remaining);
      slept += step;
      while (step > 0) {
        const chunk = mathMin(step, MAX_SLEEP_MS);
        await pause(chunk);
        step -= chunk;
      }
    }
  }, writable: false, configurable: false });

  // Permit ordinary Error subclasses and own Object-method overrides without
  // making the shared prototypes writable after the worker hardens the roots.
  function enableOverride(proto, key) {
    const desc = descriptor(proto, key);
    if (desc === undefined || !('value' in desc) || !desc.writable) return;
    const value = desc.value;
    define(proto, key, {
      get: function () { return value; },
      set: function (next) {
        if (this === proto) throw new TypeErrorCtor('cannot assign to ' + StringCtor(key) + ' of a frozen intrinsic');
        define(this, key, { value: next, writable: true, enumerable: true, configurable: true });
      }, enumerable: desc.enumerable, configurable: false,
    });
  }
  for (const key of ['constructor', 'toString', 'valueOf', 'hasOwnProperty', 'isPrototypeOf', 'propertyIsEnumerable']) enableOverride(Object.prototype, key);
  for (const ctor of [Error, EvalError, RangeError, ReferenceError, SyntaxError, TypeError, URIError, AggregateError]) {
    for (const key of ['name', 'message', 'constructor', 'toString']) enableOverride(ctor.prototype, key);
  }
  enableOverride(prototypeOf(function () {}), 'toString');
  function* generator() {}
  async function* asyncGenerator() {}
  const roots = [G, prototypeOf(async function () {}), prototypeOf(generator), prototypeOf(asyncGenerator),
    prototypeOf(generator()), prototypeOf(asyncGenerator()), prototypeOf([][Symbol.iterator]()),
    prototypeOf(new MapCtor()[Symbol.iterator]()), prototypeOf(new SetCtor()[Symbol.iterator]()),
    prototypeOf(''[Symbol.iterator]()), prototypeOf(/x/g[Symbol.matchAll]('')),
    prototypeOf((function () { return arguments; })()),
  ];
  if (typeof Iterator === 'function' && typeof Iterator.from === 'function') {
    apply(arrayPush, roots, [prototypeOf(Iterator.from({ next() { return { done: true }; } }))]);
  }
  if (typeof [].values().map === 'function') apply(arrayPush, roots, [prototypeOf([].values().map((x) => x))]);

  let state = 0;
  let resultText = '';
  let failureKind = '';
  let failureText = '';
  let failureHostPosition = null;
  const errorPrototypes = [Error, EvalError, RangeError, ReferenceError, SyntaxError,
    TypeError, URIError, AggregateError, InternalError].map(ctor => [ctor.prototype, ctor.name]);
  function ownString(object, key) {
    const desc = descriptor(object, key);
    return desc !== undefined && typeof desc.value === 'string' ? desc.value : undefined;
  }
  function describe(error) {
    try {
      if (error !== null && (typeof error === 'object' || typeof error === 'function')) {
        const proto = prototypeOf(error);
        const known = errorPrototypes.find(entry => entry[0] === proto);
        const name = ownString(error, 'name') || (known === undefined ? 'Error' : known[1]);
        const message = ownString(error, 'message') || '';
        if (name === 'RangeError' && message === 'Maximum call stack size exceeded') return ['stack', message];
        let text = name + ': ' + message;
        const stack = ownString(error, 'stack');
        if (typeof stack === 'string' && stack.length > 0) text += '\n' + stack;
        return ['script', text];
      }
      return ['script', 'uncaught ' + (typeof error === 'string' ? error : typeof error)];
    } catch (_) { return ['script', 'uncaught exception that could not be described']; }
  }
  function fail(error) {
    const position = apply(weakGet, hostRejections, [error]);
    const described = describe(error);
    failureKind = position === undefined ? described[0] : 'host_rejection';
    failureHostPosition = position === undefined ? null : position;
    failureText = described[1];
    state = 2;
  }
  function finish(value) {
    let text;
    try { text = stringify(value); } catch (error) {
      failureKind = 'unserializable';
      failureText = describe(error)[1];
      state = 2;
      return;
    }
    resultText = text === undefined ? 'null' : text;
    state = 1;
  }
  function start(main) {
    const promise = new PromiseCtor((resolve) => resolve(main()));
    apply(then, promise, [finish, fail]);
  }
  function status() { return [state, state === 1 ? resultText : failureKind, failureText, failureHostPosition]; }
  return { deliver, start, status, roots };
})
