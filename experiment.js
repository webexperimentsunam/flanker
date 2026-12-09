

  // --- FileUploadResponseComponent endpoint (Firebase Cloud Function) ---
  window.JSPSYCH_FILE_UPLOAD_ENDPOINT = 'https://us-central1-test-e4cf9.cloudfunctions.net/apiData'.replace('/apiData', '/uploadParticipantFile');
  window.JSPSYCH_EXPERIMENT_ID = '679e80f6-659e-4b43-8600-bf4bca2e00b4';


  function _publicEventId() {
    if (typeof crypto.randomUUID === 'function') return crypto.randomUUID();
    return Array.from(crypto.getRandomValues(new Uint8Array(16)), value => value.toString(16).padStart(2, '0')).join('');
  }
  function _canonicalPublicEvent(value) {
    if (Array.isArray(value)) return '[' + value.map(_canonicalPublicEvent).join(',') + ']';
    if (value !== null && typeof value === 'object') {
      return '{' + Object.keys(value).sort().map(key => JSON.stringify(key) + ':' + _canonicalPublicEvent(value[key])).join(',') + '}';
    }
    return JSON.stringify(value);
  }
  async function _publicHash(value) {
    const digest = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(_canonicalPublicEvent(value)));
    return Array.from(new Uint8Array(digest), byte => byte.toString(16).padStart(2, '0')).join('');
  }
  async function _publicEventEnvelope(record) {
    return { eventId: record.eventId, sequence: record.sequence,
      payloadHash: record.payloadHash || await _publicHash(record.payload), payload: record.payload,
      ...(record.checkpoint ? { checkpoint: record.checkpoint } : {}) };
  }
  function _bindPublicCheckpoint(checkpoint, eventId, sequence) {
    if (!checkpoint?.completed || typeof checkpoint.completed !== 'object') return checkpoint;
    return { ...checkpoint, completed: { ...checkpoint.completed, eventId, sequence } };
  }
  function _upgradePublicEvents(transaction, storeName, counterName) {
    const counters = transaction.objectStore(counterName);
    const sequences = new Map();
    transaction.objectStore(storeName).openCursor().onsuccess = event => {
      const cursor = event.target.result;
      if (!cursor) return;
      const { id, timestamp, createdAt, sessionId, ...payload } = cursor.value;
      const sequence = sequences.get(sessionId) || 0;
      cursor.update({ ...cursor.value, eventId: _publicEventId(), sequence, payload });
      sequences.set(sessionId, sequence + 1);
      counters.put({ sessionId, nextSequence: sequence + 1 });
      cursor.continue();
    };
  }


  // --- IndexedDB: unacknowledged events have no age-based expiry ---
  const TrialDB = {
    dbName: "expbuilder:public:679e80f6-659e-4b43-8600-bf4bca2e00b4:trials-v1",
    storeName: 'trials',
    counterName: 'session-sequences',
    manifestName: 'event-manifest',
    db: null,

    async init() {
      return new Promise((resolve, reject) => {
        const request = indexedDB.open(this.dbName, 3);
        
        request.onerror = () => reject(request.error);
        request.onsuccess = () => {
          this.db = request.result;
          resolve(this.db);
        };
        
        request.onupgradeneeded = (event) => {
          const db = event.target.result;
          if (!db.objectStoreNames.contains(this.storeName)) {
            const store = db.createObjectStore(this.storeName, { 
              keyPath: 'id', 
              autoIncrement: true 
            });
            store.createIndex('sessionId', 'sessionId', { unique: false });
            store.createIndex('timestamp', 'timestamp', { unique: false });
            store.createIndex('createdAt', 'createdAt', { unique: false });
          }
          if (!db.objectStoreNames.contains(this.manifestName)) {
            const manifest = db.createObjectStore(this.manifestName, { keyPath: ['sessionId', 'sequence'] });
            manifest.createIndex('sessionId', 'sessionId');
          }
          if (!db.objectStoreNames.contains(this.counterName)) {
            db.createObjectStore(this.counterName, { keyPath: 'sessionId' });
            _upgradePublicEvents(request.transaction, this.storeName, this.counterName);
          }
        };
      });
    },


    async add(trial, checkpoint = null) {
      if (!this.db) await this.init();
      const payload = JSON.parse(JSON.stringify(trial));
      const payloadHash = await _publicHash(payload);
      return new Promise((resolve, reject) => {
        const transaction = this.db.transaction([this.storeName, this.counterName, this.manifestName], 'readwrite');
        const counters = transaction.objectStore(this.counterName);
        let record;
        const request = counters.get(trialSessionId);
        request.onsuccess = () => {
          const sequence = request.result?.nextSequence || 0;
          const eventId = _publicEventId();
          const savedCheckpoint = _bindPublicCheckpoint(checkpoint, eventId, sequence);
          record = { ...payload, payload, payloadHash, checkpoint: savedCheckpoint, eventId, sequence,
            timestamp: Date.now(), createdAt: Date.now(), sessionId: trialSessionId };
          const saved = transaction.objectStore(this.storeName).add(record);
          saved.onsuccess = () => { record.id = saved.result; };
          transaction.objectStore(this.manifestName).put({ sessionId: trialSessionId,
            eventId: record.eventId, sequence, payloadHash });
          counters.put({ sessionId: trialSessionId, nextSequence: sequence + 1,
            checkpointSequence: checkpoint ? sequence : (request.result?.checkpointSequence ?? -1),
            checkpoint: savedCheckpoint || request.result?.checkpoint || null });
        };
        transaction.oncomplete = () => resolve(record);
        transaction.onerror = transaction.onabort = () => reject(transaction.error || new Error('Trial transaction aborted'));
      });
    },
    async getState() {
      if (!this.db) await this.init();
      return new Promise((resolve, reject) => {
        const transaction = this.db.transaction([this.counterName, this.manifestName], 'readonly');
        const counter = transaction.objectStore(this.counterName).get(trialSessionId);
        const manifest = transaction.objectStore(this.manifestName).index('sessionId').getAll(trialSessionId);
        transaction.oncomplete = () => resolve({ ...counter.result,
          events: manifest.result.sort((a, b) => a.sequence - b.sequence) });
        transaction.onerror = transaction.onabort = () => reject(transaction.error || new Error('Cannot read saved event set'));
      });
    },
    async syncManifest(receivedEvents = []) {
      if (!this.db) await this.init();
      const pending = await this.getAll();
      const events = [...receivedEvents, ...await Promise.all(pending.map(_publicEventEnvelope))];
      if (!events.length) return;
      return new Promise((resolve, reject) => {
        const transaction = this.db.transaction([this.counterName, this.manifestName], 'readwrite');
        const counters = transaction.objectStore(this.counterName);
        const request = counters.get(trialSessionId);
        request.onsuccess = () => {
          for (const { eventId, sequence, payloadHash } of events) {
            transaction.objectStore(this.manifestName).put({ sessionId: trialSessionId, eventId, sequence, payloadHash });
          }
          counters.put({ ...request.result, sessionId: trialSessionId,
            nextSequence: Math.max(request.result?.nextSequence || 0, ...events.map(event => event.sequence + 1)) });
        };
        transaction.oncomplete = () => resolve();
        transaction.onerror = transaction.onabort = () => reject(transaction.error || new Error('Cannot restore saved event set'));
      });
    },
    async deleteIds(ids) {
      if (!this.db) await this.init();
      return new Promise((resolve, reject) => {
        const transaction = this.db.transaction([this.storeName], 'readwrite');
        const store = transaction.objectStore(this.storeName);
        ids.forEach(id => store.delete(id));
        transaction.oncomplete = () => resolve(ids.length);
        transaction.onerror = transaction.onabort = () => reject(transaction.error || new Error('Trial deletion aborted'));
      });
    },


    async getAll(sessionId = trialSessionId) {
      if (!this.db) await this.init();
      return new Promise((resolve, reject) => {
        const transaction = this.db.transaction([this.storeName], 'readonly');
        const store = transaction.objectStore(this.storeName);
        const request = store.index('sessionId').getAll(sessionId);
        
        request.onsuccess = () => resolve(request.result);
        request.onerror = () => reject(request.error);
      });
    },

    async count() {
      if (!this.db) await this.init();
      return new Promise((resolve, reject) => {
        const transaction = this.db.transaction([this.storeName], 'readonly');
        const store = transaction.objectStore(this.storeName);
        const request = store.index('sessionId').count(trialSessionId);
        
        request.onsuccess = () => resolve(request.result);
        request.onerror = () => reject(request.error);
      });
    },

    async getN(n) {
      if (!this.db) await this.init();
      return new Promise((resolve, reject) => {
        const transaction = this.db.transaction([this.storeName], 'readonly');
        const store = transaction.objectStore(this.storeName);
        const request = store.index('sessionId').getAll(trialSessionId, n);
        
        request.onsuccess = () => resolve(request.result);
        request.onerror = () => reject(request.error);
      });
    },

    async deleteN(n) {
      if (!this.db) await this.init();
      const trials = await this.getN(n);
      return new Promise((resolve, reject) => {
        const transaction = this.db.transaction([this.storeName], 'readwrite');
        const store = transaction.objectStore(this.storeName);
        
        trials.forEach(trial => {
          store.delete(trial.id);
        });
        
        transaction.oncomplete = () => resolve(trials.length);
        transaction.onerror = () => reject(transaction.error);
      });
    },

    async clear() {
      const rows = await this.getAll();
      return this.deleteIds(rows.map(row => row.id));
    }
  };

  // --- Recolectar metadata del sistema ---
  const getMetadata = () => {
    const ua = navigator.userAgent;
    let browserName = 'Unknown';
    let browserVersion = 'Unknown';
    
    if (ua.indexOf('Firefox') > -1) {
      browserName = 'Firefox';
      browserVersion = ua.match(/Firefox\/(\d+\.\d+)/)?.[1] || 'Unknown';
    } else if (ua.indexOf('Chrome') > -1) {
      browserName = 'Chrome';
      browserVersion = ua.match(/Chrome\/(\d+\.\d+)/)?.[1] || 'Unknown';
    } else if (ua.indexOf('Safari') > -1) {
      browserName = 'Safari';
      browserVersion = ua.match(/Version\/(\d+\.\d+)/)?.[1] || 'Unknown';
    } else if (ua.indexOf('Edg') > -1) {
      browserName = 'Edge';
      browserVersion = ua.match(/Edg\/(\d+\.\d+)/)?.[1] || 'Unknown';
    }
    
    let osName = 'Unknown';
    if (ua.indexOf('Win') > -1) osName = 'Windows';
    else if (ua.indexOf('Mac') > -1) osName = 'macOS';
    else if (ua.indexOf('Linux') > -1) osName = 'Linux';
    else if (ua.indexOf('Android') > -1) osName = 'Android';
    else if (ua.indexOf('iOS') > -1) osName = 'iOS';
    
    return {
      browser: browserName,
      browserVersion: browserVersion,
      os: osName,
      screenWidth: window.screen.width,
      screenHeight: window.screen.height,
      screenResolution: `${window.screen.width}x${window.screen.height}`,
      viewportWidth: window.innerWidth,
      viewportHeight: window.innerHeight,
      language: navigator.language,
      userAgent: ua,
      startedAt: new Date().toISOString()
    };
  };
  
  const metadata = getMetadata();

  // --- Firebase config ---
  const firebaseConfig = {
    apiKey: "AIzaSyBQSjlsGoxGo78qWwbQBrNfL3-CKsoUnMY",
    authDomain: "test-e4cf9.firebaseapp.com",
    databaseURL: "https://test-e4cf9-default-rtdb.firebaseio.com",
    projectId: "test-e4cf9",
    storageBucket: "test-e4cf9.firebasestorage.app",
    messagingSenderId: "414213417080",
    appId: "1:414213417080:web:285e5fc5e2fbebd656e58d"
  };

  // --- Cargar Firebase SDK ---
  if (typeof window.firebase === 'undefined') {
    const script = document.createElement('script');
    script.src = 'https://www.gstatic.com/firebasejs/9.23.0/firebase-app-compat.js';
    script.onload = () => {
      const dbScript = document.createElement('script');
      dbScript.src = 'https://www.gstatic.com/firebasejs/9.23.0/firebase-database-compat.js';
      dbScript.onload = () => { window._firebaseReady = true; };
      document.head.appendChild(dbScript);
    };
    document.head.appendChild(script);
  } else {
    window._firebaseReady = true;
  }

  function waitForFirebase() {
    return new Promise(resolve => {
      if (window._firebaseReady) return resolve();
      const interval = setInterval(() => {
        if (window._firebaseReady) {
          clearInterval(interval);
          resolve();
        }
      }, 50);
    });
  }

 
  const Uid = "C71v82VCu8YE7lyNhr02UmB8g5k1";

  const _publicStorageKeys = {"sessionId":"expbuilder:public:679e80f6-659e-4b43-8600-bf4bca2e00b4:session-id","participant":"expbuilder:public:679e80f6-659e-4b43-8600-bf4bca2e00b4:participant-number","captchaPassed":"expbuilder:public:679e80f6-659e-4b43-8600-bf4bca2e00b4:captcha-passed","resumeTrial":"expbuilder:public:679e80f6-659e-4b43-8600-bf4bca2e00b4:resume-trial","recoverySessions":"expbuilder:public:679e80f6-659e-4b43-8600-bf4bca2e00b4:recovery-sessions","trialDatabase":"expbuilder:public:679e80f6-659e-4b43-8600-bf4bca2e00b4:trials-v1"};

  
  
  {
    const readBranchRuleValue = function _F(n,e){let t=e.column||"";if(!t&&e.componentIdx&&e.prop?t=`${e.componentIdx}_${e.prop}`:!t&&e.prop&&(t=e.prop),!t)return;if(n[t]!==void 0)return n[t];const r=t.split("_");if(r.length<2)return;const i=r[r.length-1],s=`${r.slice(0,-1).join("_")}_response`,a=n[s];if(!(!a||typeof a!="object"||Array.isArray(a)))return a[i]};
const compareBranchValue = function AF(n,e){if(Array.isArray(n)){const s=n.includes(e.value)||n.includes(String(e.value));return e.op==="=="?s:e.op==="!="?!s:!1}const t=Number.parseFloat(String(n)),r=Number.parseFloat(String(e.value)),i=!Number.isNaN(t)&&!Number.isNaN(r);switch(e.op){case"==":return i?t===r:String(n)===String(e.value);case"!=":return i?t!==r:String(n)!==String(e.value);case">":return i&&t>r;case"<":return i&&t<r;case">=":return i&&t>=r;case"<=":return i&&t<=r;default:return!1}};
const evaluateBranchCondition = function yhe(n,e){return Array.isArray(e.rules)?e.rules.every(t=>{const r=_F(n,t);return r!==void 0&&AF(r,t)}):!1};
const findLatestTrialData = function bhe(n,e){for(let t=n.length-1;t>=0;t-=1){const r=n[t];if([r.builder_id,r.trial_id,r.loop_id].some(s=>String(s)===String(e)))return r}return null};
const evaluateReferencedCondition = function Y9e(n,e){return Array.isArray(e.rules)?e.rules.every(t=>{if(t.trialId===null||t.trialId===void 0)return!1;const r=bhe(n,t.trialId);if(!r)return!1;const i=_F(r,t);return i!==void 0&&AF(i,t)}):!1};
const decideBranch = function K9e(n,e,t,r){const i=s=>{if(s!=null&&s!=="FINISH_EXPERIMENT"&&!e.some(a=>String(a)===String(s)))throw new Error("Branch destination has no configured connection")};i(r);for(const s of t)if(i(s.nextTrialId),!!yhe(n,s))return{targetId:s.nextTrialId??null,conditionId:s.id??null,customParameters:s.customParameters??null,usedDefault:!1};return{targetId:r,conditionId:null,customParameters:null,usedDefault:!0}};
const _F = readBranchRuleValue;
const AF = compareBranchValue;
const yhe = evaluateBranchCondition;
const bhe = findLatestTrialData;
const Y9e = evaluateReferencedCondition;
const K9e = decideBranch;
    window.ExpBuilderBranching = {
      readRuleValue: readBranchRuleValue,
      compareValue: compareBranchValue,
      evaluateCondition: evaluateBranchCondition,
      evaluateReferencedCondition: evaluateReferencedCondition,
      decide: decideBranch
    };
  }
  
  
  (() => {
    const pendingOperations = new Set();
    const idleWaiters = new Set();

    const notifyIfIdle = () => {
      if (pendingOperations.size > 0) return;
      for (const resolve of idleWaiters) resolve();
      idleWaiters.clear();
    };
    const start = () => {
      const token = Object.freeze({});
      pendingOperations.add(token);
      return token;
    };
    const finish = token => {
      pendingOperations.delete(token);
      notifyIfIdle();
    };

    window.ExpBuilderPersistence = Object.freeze({
      start,
      finish,
      track(operation) {
        const token = start();
        Promise.resolve(operation).then(
          () => finish(token),
          () => finish(token)
        );
        return operation;
      },
      pendingCount() {
        return pendingOperations.size;
      },
      async whenIdle() {
        while (pendingOperations.size > 0) {
          await new Promise(resolve => idleWaiters.add(resolve));
        }
      }
    });
  })();

  
  (() => {
    const RESUME_TRIAL_KEY = "expbuilder:public:679e80f6-659e-4b43-8600-bf4bca2e00b4:resume-trial";
    let pendingBranch = null;
    let deferredResume = null;

    const normalizeId = value => value == null ? null : String(value);
    const emit = (type, payload) => window.ExpBuilderRuntime?.emit(type, payload || {});
    const currentManifest = () => {
      const manifest = window.ExpBuilderExecutionAddresses;
      return manifest?.version === 3 ? manifest : null;
    };
    const resolveAddress = targetId =>
      currentManifest()?.addressesByTarget?.[normalizeId(targetId)] ?? null;
    const validateResume = decision => {
      const manifest = currentManifest();
      const finished = decision.targetId === "FINISH_EXPERIMENT";
      const address = finished ? { enterLoopIds: [] } : resolveAddress(decision.targetId);
      // Authoring revisions also change for names and presentation. Validate
      // the saved execution references against the current manifest instead.
      if (!manifest || !address) {
        throw new Error('The saved navigation destination does not match this experiment');
      }
      if (address.enterLoopIds.length < decision.loops.length ||
          decision.loops.some((frame, index) => address.enterLoopIds[index] !== frame.loopId)) {
        throw new Error('The saved navigation has an invalid loop path');
      }
      const validateQueue = (state, ownerId) => {
        if (!state || !Array.isArray(state.entries) || !Number.isInteger(state.index) ||
            state.index < 0 || state.index > state.entries.length) {
          throw new Error('The saved timeline cursor is invalid');
        }
        for (const entry of state.entries) {
          const entryAddress = resolveAddress(entry.id);
          const target = entry.targetId == null ? null : resolveAddress(entry.targetId);
          if (entryAddress?.targetOwnerId !== ownerId ||
              (entry.targetId != null && (entryAddress.targetKind !== 'loop' ||
                !target?.enterLoopIds.includes(String(entry.id))))) {
            throw new Error('The saved timeline destination is invalid');
          }
        }
        if (state.deferred && state.deferred.targetId !== 'FINISH_EXPERIMENT' &&
            resolveAddress(state.deferred.targetId)?.targetKind !== 'trial') {
          throw new Error('The saved timeline destination is invalid');
        }
      };
      validateQueue(decision.globalRouting.nativeTimeline, null);
      if (finished && decision.globalRouting.nativeTimeline.index !== decision.globalRouting.nativeTimeline.entries.length) {
        throw new Error('A finished route cannot contain future entries');
      }
      for (const frame of decision.loops) {
        const loop = definitions.get(frame.loopId);
        if (loop?.kind !== 'loop' || !Array.isArray(loop.node.timeline_variables) ||
            frame.order.length !== loop.node.timeline_variables.length ||
            frame.order.some(index => index >= loop.node.timeline_variables.length)) {
          throw new Error('The saved loop order does not match its stimuli');
        }
        // The generated getter validates saved repetitions before any trial runs.
        void loop.node.repetitions;
        validateQueue(frame.routing.nativeTimeline, frame.loopId);
      }
      if (!finished) {
        const queues = [decision.globalRouting.nativeTimeline, ...decision.loops.map(frame => frame.routing.nativeTimeline)];
        for (const [depth, queue] of queues.entries()) {
          const expected = address.enterLoopIds[depth] ?? String(decision.targetId);
          if (queue.entries[queue.index]?.id !== expected) {
            throw new Error('The saved timeline cursor does not reach its destination');
          }
        }
      }
    };
    const acknowledgeBranch = data => {
      const request = pendingBranch;
      if (!request || request.acknowledged ||
          String(data?.builder_id ?? data?.trial_id) !== String(request.source.builder_id ?? request.source.trial_id) ||
          data?.trial_index !== request.source.trial_index) return;
      request.acknowledged = true;
      Promise.resolve().then(() => window.ExpBuilderPersistence?.whenIdle?.()).then(() => {
        if (pendingBranch !== request) return;
        pendingBranch = null;
        emit('branch-persisted', { targetId: request.targetId });
        nativeRuntime.resumeExperiment();
      }).catch(error => window.ExpBuilderRuntime?.reportError(error, { source: 'branch-persistence-barrier' }));
    };


    const loopFrames = [];
    const preparedLoops = new Map();
    let restoredLoops = new Map();
    let cursorCheckpointsEnabled = false;
    const cloneResumeValue = value => JSON.parse(JSON.stringify(value));
    const globalRouteSnapshot = () => ({ nativeTimeline: nativeRootSnapshot() });
    const loopSnapshots = () => loopFrames.map(frame => ({
      loopId: frame.loopId,
      order: frame.order,
      cursor: frame.cursor,
      repetition: frame.repetition,
      cycleRows: frame.cycleRows,
      routing: frame.readRouting()
    }));
    const cursorCheckpoint = (targetId, completed, afterCompleted) => ({
      version: 3,
      experimentRevision: currentManifest()?.revision ?? null,
      completed,
      cursor: {
        targetId: String(targetId),
        afterCompleted,
        loops: loopSnapshots(),
        globalRouting: globalRouteSnapshot()
      }
    });
    const restoreCursor = decision => {
      if (decision.kind !== 'cursor') return;
      restoredLoops = new Map(decision.loops.map(frame => [frame.loopId, frame]));
      cursorCheckpointsEnabled = true;
    };
    const sampleLoop = (loopId, indices, randomize, conditional) => {
      const key = String(loopId);
      let frame = preparedLoops.get(key);
      if (!frame || !frame.active) {
        const saved = restoredLoops.get(key);
        restoredLoops.delete(key);
        if (saved && (saved.order.some(index => !indices.includes(index)) ||
            saved.order.length !== indices.length)) {
          throw new Error('The saved loop order does not match its stimuli');
        }
        frame = {
          loopId: key,
          repetition: saved?.repetition ?? 0,
          cursor: saved?.cursor ?? 0,
          order: saved?.order ?? null,
          cycleRows: saved?.cycleRows ?? [],
          savedRouting: saved?.routing ?? null,
          conditional,
          repeatCycle: false
        };
        preparedLoops.set(key, frame);
      } else {
        if (!frame.repeatCycle) frame.repetition++;
        frame.cursor = 0;
        frame.order = null;
        frame.cycleRows = [];
        frame.repeatCycle = false;
      }
      if (!frame.order) {
        frame.order = indices.slice();
        if (randomize) {
          for (let index = frame.order.length - 1; index > 0; index--) {
            const other = Math.floor(Math.random() * (index + 1));
            [frame.order[index], frame.order[other]] =
              [frame.order[other], frame.order[index]];
          }
        }
      }
      return frame.order.slice(frame.cursor);
    };
    const remainingLoopRepetitions = (loopId, repetitions) => {
      const saved = restoredLoops.get(String(loopId));
      if (saved && saved.repetition >= repetitions) {
        throw new Error('The saved loop repetition no longer exists');
      }
      return repetitions - (saved?.repetition ?? 0);
    };
    const startLoop = (loopId, readRouting, writeRouting) => {
      const key = String(loopId);
      const frame = preparedLoops.get(key);
      if (!frame) throw new Error('The loop has no sampled execution order');
      frame.readRouting = readRouting;
      frame.active = true;
      if (frame.savedRouting) writeRouting(frame.savedRouting);
      frame.savedRouting = null;
      loopFrames.push(frame);
      cursorCheckpointsEnabled = true;
    };
    const finishLoop = loopId => {
      const key = String(loopId);
      const index = loopFrames.findIndex(frame => frame.loopId === key);
      if (index !== -1) loopFrames.splice(index);
      preparedLoops.delete(key);
    };
    const finishLoopRow = loopId => {
      const frame = preparedLoops.get(String(loopId));
      if (frame) frame.cursor++;
    };
    const finishLoopCycle = (loopId, shouldRepeat) => {
      const frame = preparedLoops.get(String(loopId));
      if (frame) frame.repeatCycle = Boolean(shouldRepeat);
    };
    const loopResults = loopId =>
      preparedLoops.get(String(loopId))?.cycleRows ?? null;
    const checkpointTrialStart = trialData => {
      if (!cursorCheckpointsEnabled) return;
      nativeTransition = null;
      const targetId = trialData?.builder_id ?? trialData?.trial_id;
      if (targetId === undefined || targetId === null) return;
      let previous = null;
      try {
        previous = JSON.parse(localStorage.getItem(RESUME_TRIAL_KEY) || 'null');
      } catch (_error) { /* A new valid cursor replaces a damaged checkpoint. */ }
      localStorage.setItem(RESUME_TRIAL_KEY, JSON.stringify(cursorCheckpoint(
        targetId, previous?.completed ?? null, false
      )));
    };
    const checkpointTrialComplete = (data, fallback) => {
      if (!cursorCheckpointsEnabled) return fallback;
      for (const frame of loopFrames) {
        if (frame.conditional) frame.cycleRows.push(cloneResumeValue(data));
      }
      const transition = transitionCheckpoint(data, fallback);
      if (transition) return transition;
      return cursorCheckpoint(
        data.builder_id ?? data.trial_id,
        fallback.completed,
        true
      );
    };


    const definitions = new Map();
    const nativeScopes = [];
    const branchDecisions = new WeakMap();
    let nativeRuntime = null;
    let nativeSerial = 0;
    let nativeResume = null;
    let resumeArrived = false;
    let skippedCompletedTarget = false;
    let nativeTransition = null;
    let checkpointNextFrame = null;
    let selectedPreview = false;
    const scopeKey = id => id === null ? 'root' : String(id);
    const scopeSnapshot = scope => ({
      entries: cloneResumeValue(scope.entries), index: scope.index + (checkpointNextFrame === scope ? 1 : 0),
      deferred: scope.deferred || null
    });
    const nativeRootSnapshot = () => nativeScopes.length
      ? scopeSnapshot(nativeScopes[0]) : null;
    const normalEntries = id => {
      const entry = currentManifest()?.entries?.[scopeKey(id)];
      return entry == null ? [] : [{ id: String(entry) }];
    };
    const routeEntries = (ownerId, targetId, options = {}) => {
      const address = resolveAddress(targetId);
      if (!address) throw new Error('Navigation target has no compiled execution address');
      const path = address.enterLoopIds;
      const ownerIndex = ownerId === null ? -1 : path.indexOf(ownerId);
      if (ownerId !== null && ownerIndex < 0) throw new Error('Target is outside the retained scope');
      const entryId = path[ownerIndex + 1] ?? String(targetId);
      const entry = {
        id: entryId, targetId: entryId === String(targetId) ? null : String(targetId),
        parameterTarget: String(targetId), parameters: options.parameters ?? null
      };
      const entries = [entry];
      return entries;
    };
    const replaceFuture = (scope, entries) => {
      // Never move or remove an entry at/before the native iterator's cursor.
      scope.entries.splice(scope.index + 1, scope.entries.length, ...entries);
      scope.queue.splice(scope.index + 1, scope.queue.length,
        ...entries.map(entry => makeEntry(scope, entry)));
    };
    const closeNativeScopes = index => {
      const exited = nativeScopes.splice(index);
      for (const scope of exited) {
        preparedLoops.delete(scope.id);
        restoredLoops.delete(scope.id);
      }
      const frameIndex = loopFrames.findIndex(frame => exited.some(scope => scope.id === frame.loopId));
      if (frameIndex !== -1) loopFrames.splice(frameIndex);
      return exited;
    };
    const performTransition = (targetId, options = {}) => {
      if (targetId === 'FINISH_EXPERIMENT') {
        const root = nativeScopes[0];
        replaceFuture(root, []);
        if (nativeScopes.length > 1) {
          const name = nativeScopes[1].name;
          closeNativeScopes(1);
          nativeRuntime.abortTimelineByName(name);
        }
        return root;
      }
      const address = resolveAddress(targetId);
      if (!address) throw new Error('Navigation target has no compiled execution address');
      let commonIndex = 0;
      for (let index = 1; index < nativeScopes.length; index++) {
        if (nativeScopes[index].id !== address.enterLoopIds[index - 1]) break;
        commonIndex = index;
      }
      const common = nativeScopes[commonIndex];
      if (!common) throw new Error('There is no active native timeline');
      replaceFuture(common, routeEntries(common.id, String(targetId), options));
      if (nativeScopes.length > commonIndex + 1) {
        const name = nativeScopes[commonIndex + 1].name;
        // Aborted timelines do not run on_timeline_finish: clean their state now.
        closeNativeScopes(commonIndex + 1);
        nativeRuntime.abortTimelineByName(name);
      }
      emit('navigation-transition', { targetId: String(targetId), retainedScope: common.id });
      return common;
    };
    const deferOrdinaryExit = (sourceId, targetId, options) => {
      const frame = nativeScopes[nativeScopes.length - 1];
      const address = resolveAddress(targetId);
      if (!frame || frame.id === null || !options.usedDefault || !address ||
          address.enterLoopIds.includes(frame.id)) return false;
      frame.deferred = { targetId: String(targetId), options };
      replaceFuture(frame, []);
      return true;
    };
    const requestBranch = (data, decision) => {
      branchDecisions.set(data, decision);
      let targetId = decision.targetId;
      if (selectedPreview && targetId != null && targetId !== 'FINISH_EXPERIMENT' && !resolveAddress(targetId)) targetId = null;
      const frame = nativeScopes[nativeScopes.length - 1];
      if (!frame) return;
      const sourceId = data.builder_id ?? data.trial_id ?? null;
      if (targetId == null) {
        replaceFuture(frame, []);
      } else {
        if (targetId !== 'FINISH_EXPERIMENT' && resolveAddress(targetId)?.targetKind !== 'trial') {
          throw new Error('Branch destination must be a compiled trial');
        }
        const options = { parameters: decision.customParameters ?? null,
          usedDefault: Boolean(decision.usedDefault && decision.conditionId == null) };
        emit('branch-decision', { sourceId, targetId, conditionId: decision.conditionId ?? null,
          usedDefault: options.usedDefault });
        if (!deferOrdinaryExit(sourceId, targetId, options)) {
          const retained = performTransition(targetId, options);
          nativeTransition = retained ? { source: data, targetId, frame: retained } : null;
        }
      }
      // on_finish must return so on_data_update can durably acknowledge this result.
      pendingBranch = { source: data, targetId, acknowledged: false };
      nativeRuntime.pauseExperiment();
    };
    const takeParameters = targetId => {
      for (let index = nativeScopes.length - 1; index >= 0; index--) {
        const entry = nativeScopes[index].current;
        if (entry?.parameterTarget === String(targetId) && entry.parameters) {
          const parameters = entry.parameters;
          for (const scope of nativeScopes) {
            if (scope.current?.parameterTarget === String(targetId)) scope.current.parameters = null;
          }
          return parameters;
        }
      }
      return null;
    };
    function makeEntry(scope, entry) {
      const definition = definitions.get(entry.id);
      if (!definition) throw new Error('Missing compiled timeline definition: ' + entry.id);
      const node = definition.kind === 'loop' ? makeLoop(entry, definition.node) : definition.node;
      return {
        timeline: [node],
        on_timeline_start() {
          scope.index = scope.entries.indexOf(entry);
          scope.current = entry;
          if (nativeResume && !resumeArrived && entry.id === String(nativeResume.targetId)) {
            resumeArrived = true;
            emit('resume-target-enter', { targetId: resolveAddress(entry.id)?.targetId });
          } else if (entry.parameterTarget === entry.id) {
            emit('branch-target-enter', { targetId: resolveAddress(entry.id)?.targetId });
          }
        },
        conditional_function() {
          if (nativeResume?.afterCompleted && !skippedCompletedTarget &&
              entry.id === String(nativeResume.targetId)) {
            skippedCompletedTarget = true;
            scope.index = scope.entries.indexOf(entry);
            scope.current = entry;
            return false;
          }
          return true;
        }
      };
    }
    function makeLoop(entry, definition) {
      const id = entry.id;
      const name = 'expbuilder-loop-' + id + '-' + (++nativeSerial);
      let scope;
      let savedRow = null;
      let firstRow = true;
      const row = {
        timeline: [],
        on_timeline_start() {
          scope.deferred = null;
          let entries;
          if (firstRow && savedRow) {
            entries = savedRow.entries.slice(savedRow.index);
            scope.deferred = savedRow.deferred;
          } else if (firstRow && entry.targetId) {
            entries = routeEntries(id, entry.targetId, { ...entry, parameters: entry.parameters });
          } else entries = normalEntries(id);
          firstRow = false;
          scope.index = -1;
          scope.entries = entries;
          scope.queue = row.timeline;
          row.timeline.splice(0, row.timeline.length, ...entries.map(item => makeEntry(scope, item)));
        },
        on_timeline_finish() { finishLoopRow(id); }
      };
      return {
        ...definition, name, timeline: [row],
        on_timeline_start() {
          scope = { id, name, entries: [], queue: row.timeline, index: -1, deferred: null };
          nativeScopes.push(scope);
          startLoop(id, () => ({ nativeTimeline: scopeSnapshot(scope) }), state => {
            savedRow = state.nativeTimeline ?? null;
          });
          definition.on_timeline_start?.();
        },
        on_timeline_finish() {
          const deferred = scope.deferred;
          const index = nativeScopes.indexOf(scope);
          if (index !== -1) nativeScopes.splice(index);
          finishLoop(id);
          definition.on_timeline_finish?.();
          if (deferred &&
              !deferOrdinaryExit(id, deferred.targetId, deferred.options)) {
            performTransition(deferred.targetId, deferred.options);
          } else if (!deferred) {
            const next = currentManifest()?.loopContinuations?.[id];
            const parent = nativeScopes[nativeScopes.length - 1];
            if (parent && next != null) replaceFuture(parent, [{ id: String(next) }]);
          }
        }
      };
    }
    const registerTrial = (id, node) => definitions.set(String(id), { kind: 'trial', node });
    const registerLoop = (id, node, metadata) => definitions.set(String(id), { kind: 'loop', node, metadata });
    const attach = (jsPsych, timeline) => {
      if (!definitions.size && !deferredResume) return;
      if (!currentManifest()?.scopes) throw new Error('Unsupported execution manifest');
      nativeRuntime = jsPsych;
      nativeResume = deferredResume;
      if (nativeResume) validateResume(nativeResume);
      skippedCompletedTarget = false;
      resumeArrived = false;
      const savedRoot = nativeResume?.globalRouting.nativeTimeline;
      const entries = savedRoot ? savedRoot.entries.slice(savedRoot.index) : normalEntries(null);
      const root = { id: null, name: 'expbuilder-root', entries, queue: [], index: -1 };
      root.queue = entries.map(entry => makeEntry(root, entry));
      const authored = new Set([...definitions.values()].map(item => item.node));
      const setup = timeline.filter(node => !authored.has(node));
      timeline.splice(0, timeline.length, ...setup, {
        name: root.name, timeline: root.queue,
        on_timeline_start() { nativeScopes.push(root); cursorCheckpointsEnabled = true; }
      });
    };
    
    const attachPreview = (jsPsych, timeline) => {
      const idsByNode = new Map([...definitions].map(([id, definition]) => [definition.node, id]));
      const scopes = { root: [] };
      const entries = { root: null };
      const loopContinuations = {};
      const addressesByTarget = {};
      const visit = (id, ownerId, path) => {
        if (addressesByTarget[id]) throw new Error('Preview item has multiple owners');
        const definition = definitions.get(id);
        addressesByTarget[id] = { targetId: id, targetKind: definition.kind, targetOwnerId: ownerId, enterLoopIds: path };
        scopes[scopeKey(ownerId)].push(id);
        if (definition.kind === 'loop') {
          scopes[id] = [];
          entries[id] = definition.metadata?.entryItemId == null ? null : String(definition.metadata.entryItemId);
          loopContinuations[id] = definition.metadata?.nextItemId == null ? null : String(definition.metadata.nextItemId);
          for (const child of definition.node.timeline) {
            const childId = idsByNode.get(child);
            if (childId) visit(childId, id, [...path, id]);
          }
        }
      };
      for (const node of timeline) {
        const id = idsByNode.get(node);
        if (id) visit(id, null, []);
      }
      entries.root = scopes.root[0] ?? null;
      window.ExpBuilderExecutionAddresses = {
        version: 3, entries, loopContinuations, revision: 'selected-preview', nextBySource: {}, scopes, allScopes: scopes, addressesByTarget
      };
      selectedPreview = true;
      attach(jsPsych, timeline);
    };

    const transitionCheckpoint = (data, fallback) => {
      if (!nativeTransition || nativeTransition.source !== data) return null;
      checkpointNextFrame = nativeTransition.frame;
      try {
        return cursorCheckpoint(nativeTransition.targetId, fallback.completed, false);
      } finally {
        checkpointNextFrame = null;
      }
    };

    window.ExpBuilderNavigation = Object.freeze({
      registerTrial, registerLoop, attach, attachPreview, requestBranch,
      takeParameters, decisionFor: data => branchDecisions.get(data),
      sampleLoop, remainingLoopRepetitions, startLoop, finishLoop,
      finishLoopRow, finishLoopCycle, loopResults,
      checkpointTrialStart, checkpointTrialComplete,
      activateResume(decision) {
        if (decision?.kind !== "cursor" || decision.targetId == null || deferredResume || pendingBranch) return false;
        restoreCursor(decision);
        deferredResume = { ...decision, targetId: String(decision.targetId) };
        return true;
      },
      onTrialPersisted(data) { acknowledgeBranch(data); },
      isTransitionPending() { return pendingBranch !== null; },
      clearTransientState() {
        nativeScopes.length = 0;
        nativeTransition = null;
        loopFrames.length = 0;
        preparedLoops.clear();
        restoredLoops.clear();
        cursorCheckpointsEnabled = false;
        pendingBranch = null;
        deferredResume = null;
        localStorage.removeItem(RESUME_TRIAL_KEY);
      }
    });
  })();

  function _createResumeCheckpoint(trialData) {
    const data = trialData || {};
    const checkpoint = {
      completed: {
        builderId: data.builder_id ?? data.trial_id ?? null,
        trialIndex: data.trial_index ?? null
      }
    };
    return window.ExpBuilderNavigation.checkpointTrialComplete(data, checkpoint);
  }
  function _resolveResumeBranch(resumeRaw) {
    if (!resumeRaw) return null;
    try {
      const d = JSON.parse(resumeRaw);
      if (d.version === 3) {
        const cursor = d.cursor;
        if (typeof d.experimentRevision !== 'string' || !d.experimentRevision ||
            !cursor || cursor.targetId === undefined || cursor.targetId === null ||
            !Array.isArray(cursor.loops) || !cursor.globalRouting ||
            cursor.loops.some(frame => typeof frame.loopId !== 'string' ||
              !Array.isArray(frame.order) || frame.order.length === 0 ||
              frame.order.some(index => !Number.isInteger(index) || index < 0) ||
              new Set(frame.order).size !== frame.order.length ||
              !Number.isInteger(frame.cursor) || frame.cursor < 0 ||
              frame.cursor >= frame.order.length ||
              !Number.isInteger(frame.repetition) || frame.repetition < 0 ||
              !Array.isArray(frame.cycleRows) || !frame.routing)) return null;
        return {
          kind: 'cursor',
          sourceId: d.completed?.builderId ?? null,
          targetId: String(cursor.targetId),
          experimentRevision: d.experimentRevision,
          afterCompleted: Boolean(cursor.afterCompleted),
          loops: cursor.loops,
          globalRouting: cursor.globalRouting
        };
      }

      return null;
    } catch (error) {
      return null;
    }
  }


  // --- Session Name Configuration ---
  const _SESSION_NAME_TOKENS = [{"id": "mxf2owdn9mu", "type": "customText", "dateFormat": "YYYY-MM-DD", "timeFormat": "HH-mm-ss", "randomLength": 6, "customValue": "FT", "counterDigits": 3}, {"id": "mxf2p8af9w3", "type": "counter", "dateFormat": "YYYY-MM-DD", "timeFormat": "HH-mm-ss", "randomLength": 6, "customValue": "", "counterDigits": 3}, {"id": "mxf2pabkxog", "type": "date", "dateFormat": "YYYY-MM-DD", "timeFormat": "HH-mm-ss", "randomLength": 6, "customValue": "", "counterDigits": 3}, {"id": "mxf2papys78", "type": "time", "dateFormat": "YYYY-MM-DD", "timeFormat": "HH-mm-ss", "randomLength": 6, "customValue": "", "counterDigits": 3}];
  const _SESSION_NAME_SEPARATOR = "_";
  function _generateSessionName(participantNumber) {
    if (!_SESSION_NAME_TOKENS || _SESSION_NAME_TOKENS.length === 0) return null;
    const _now = new Date();
    const _pad = (n, len) => String(n).padStart(len != null ? len : 2, '0');
    const _y = _now.getFullYear();
    const _mo = _pad(_now.getMonth() + 1);
    const _d = _pad(_now.getDate());
    const _h = _pad(_now.getHours());
    const _mi = _pad(_now.getMinutes());
    const _s = _pad(_now.getSeconds());
    const _parts = _SESSION_NAME_TOKENS.map(function(_token) {
      switch (_token.type) {
        case 'date': {
          if (_token.dateFormat === 'YYYYMMDD') return _y + '' + _mo + _d;
          if (_token.dateFormat === 'DD-MM-YYYY') return _d + '-' + _mo + '-' + _y;
          if (_token.dateFormat === 'MM-DD-YYYY') return _mo + '-' + _d + '-' + _y;
          return _y + '-' + _mo + '-' + _d;
        }
        case 'time': {
          if (_token.timeFormat === 'HH-mm') return _h + '-' + _mi;
          if (_token.timeFormat === 'HHmmss') return _h + '' + _mi + _s;
          return _h + '-' + _mi + '-' + _s;
        }
        case 'randomAlpha': {
          const _chars = 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789';
          return Array.from({ length: _token.randomLength || 6 }, function() {
            return _chars[Math.floor(Math.random() * _chars.length)];
          }).join('');
        }
        case 'customText': return _token.customValue || '';
        case 'counter': {
          if (participantNumber == null) return '__CNT__';
          return _pad(participantNumber, _token.counterDigits || 3);
        }
        default: return '';
      }
    }).filter(function(p) { return p !== ''; });
    const _hasUnique = _SESSION_NAME_TOKENS.some(function(t) { return t.type === 'randomAlpha' || t.type === 'counter'; });
    if (!_hasUnique && _parts.length > 0) {
      const _rc = 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789';
      _parts.push(Array.from({ length: 6 }, function() { return _rc[Math.floor(Math.random() * _rc.length)]; }).join(''));
    }
    return _parts.length > 0 ? _parts.join(_SESSION_NAME_SEPARATOR) : null;
  }
  function _sessionNameHasDynamic() {
    return _SESSION_NAME_TOKENS.some(function(t) { return t.type === 'counter'; });
  }

  // Recuperar sessionId de localStorage o crear uno nuevo
  let trialSessionId = localStorage.getItem(_publicStorageKeys.sessionId);
  let storedParticipantNumber = localStorage.getItem(_publicStorageKeys.participant);
  let isResuming = false;
  
  if (!trialSessionId) {
    // If there are counter tokens, use UUID as initial ID (counter needs participantNumber).
    // Otherwise use the generated name directly.
    if (_sessionNameHasDynamic()) {
      trialSessionId = (crypto.randomUUID
        ? crypto.randomUUID()
        : Math.random().toString(36).slice(2, 10));
    } else {
      trialSessionId = _generateSessionName(null) || (crypto.randomUUID
        ? crypto.randomUUID()
        : Math.random().toString(36).slice(2, 10));
    }
  } else {
    isResuming = true;
  }

  // Set JSPSYCH_SESSION_ID immediately so file uploads always have the current sessionId
  window.JSPSYCH_SESSION_ID = trialSessionId;
  // Keep the identity even if registration commits but its HTTP response is lost.
  localStorage.setItem(_publicStorageKeys.sessionId, trialSessionId);

  let participantNumber;

  
  const _publicSettingsError = function She(n){if(!n||typeof n!="object"||Array.isArray(n))return"Complete public settings are required.";function e(a,o){return a!==null&&typeof a=="object"&&!Array.isArray(a)&&Object.keys(a).length===o.length&&Object.keys(a).every(l=>o.includes(l))}const t=(a,o,l)=>typeof a=="number"&&Number.isSafeInteger(a)&&a>=o&&a<=l,{batchConfig:r,recruitmentConfig:i,captchaConfig:s}=n;return e(r,["useIndexedDB","batchSize","resumeTimeoutMinutes"])?typeof r.useIndexedDB!="boolean"?"Use IndexedDB must be a boolean.":t(r.batchSize,0,Number.MAX_SAFE_INTEGER)?t(r.resumeTimeoutMinutes,1,1440)?e(i,["platform","prolificCompletionCode"])?typeof i.platform!="string"||!["none","prolific","mturk"].includes(i.platform)?"Recruitment platform must be none, prolific or mturk.":typeof i.prolificCompletionCode!="string"?"Prolific Completion Code must be a string.":e(s,["enabled","provider","siteKey"])?typeof s.enabled!="boolean"?"CAPTCHA enabled must be a boolean.":typeof s.provider!="string"||!["hcaptcha","recaptcha"].includes(s.provider)?"CAPTCHA provider must be hcaptcha or recaptcha.":typeof s.siteKey!="string"?"CAPTCHA Site Key must be a string.":s.enabled&&!s.siteKey.trim()?"CAPTCHA Site Key is required when CAPTCHA is enabled.":null:"Complete CAPTCHA configuration is required.":"Complete recruitment configuration is required.":"Resume Timeout must be an integer from 1 to 1440 minutes.":"Batch Size must be a nonnegative safe integer.":"Complete batch configuration is required."};
  const _publicWriter = { connectionId: crypto.randomUUID(), writeToken: crypto.randomUUID() + crypto.randomUUID(), connectionGeneration: 0 };
  async function createSession(action = 'createSession', renewConnection = false) {
    const sessionName = !_sessionNameHasDynamic() ? _generateSessionName(null) : null;
    const response = await fetch("https://us-central1-test-e4cf9.cloudfunctions.net/apiData", {
      method: 'POST', headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ action, experimentID: "679e80f6-659e-4b43-8600-bf4bca2e00b4", sessionId: trialSessionId,
        sessionProtocolVersion: 3,
        ..._publicWriter, renewConnection, metadata, ...(sessionName && { sessionName }) })
    });
    const result = await response.json();
    if (result?.decision && result.sessionProtocolVersion === 3) {
      const settingsError = _publicSettingsError(result.configuration);
      if (settingsError) throw new Error('Invalid session settings: ' + settingsError);
      return result;
    }
    throw new Error(result?.message || 'This publication requires the current session service');
  }


  async function _updateSessionName(sessionId, sessionName) {
    try {
      await fetch("https://us-central1-test-e4cf9.cloudfunctions.net/apiData", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ action: "updateSessionName", experimentID: "679e80f6-659e-4b43-8600-bf4bca2e00b4", sessionId, sessionName }),
      });
    } catch (e) {}
  }

  
  // --- Loading overlay ---
  // Read body background at runtime to match canvas styles injected via <style>
  const _bgColor = (getComputedStyle(document.body).backgroundColor || '').trim();
  const _overlayBg = _bgColor && _bgColor !== 'rgba(0, 0, 0, 0)' && _bgColor !== 'transparent' ? _bgColor : '#fff';
  const _loadingOverlay = document.createElement('div');
  _loadingOverlay.id = 'jspsych-loading-overlay';
  _loadingOverlay.style.cssText = [
    'position:fixed', 'inset:0', 'z-index:9999',
    'display:flex', 'flex-direction:column',
    'align-items:center', 'justify-content:center',
    'background:' + _overlayBg, 'gap:20px',
    'font-family:sans-serif'
  ].join(';');
  _loadingOverlay.innerHTML = `
    <div style="width:48px;height:48px;border:5px solid #e0e0e0;border-top-color:#555;border-radius:50%;animation:_spin 0.8s linear infinite"></div>
    <p id="jspsych-loading-msg" style="margin:0;color:#555;font-size:15px">Initializing experiment…</p>
    <style>@keyframes _spin{to{transform:rotate(360deg)}}</style>
  `;
  document.body.appendChild(_loadingOverlay);

  function _setLoadingMsg(msg) {
    const el = document.getElementById('jspsych-loading-msg');
    if (el) el.textContent = msg;
  }

  function _hideLoading() {
    const el = document.getElementById('jspsych-loading-overlay');
    if (el) el.remove();
  }

  function _clearCompletedTrialVisuals() {
    [
      'jspsych-dynamic-visual-bridge',
      'jspsych-dynamic-persistent-visual'
    ].forEach(function(id) {
      const el = document.getElementById(id);
      if (el) el.remove();
    });
  }

  function _showSuccess() {
    _hideLoading();
    _clearCompletedTrialVisuals();
    const overlay = document.createElement('div');
    overlay.id = 'jspsych-loading-overlay';
    overlay.style.cssText = [
      'position:fixed', 'inset:0', 'z-index:9999',
      'display:flex', 'flex-direction:column',
      'align-items:center', 'justify-content:center',
      'background:' + _overlayBg, 'gap:16px',
      'font-family:sans-serif'
    ].join(';');
    overlay.innerHTML = `
      <svg xmlns="http://www.w3.org/2000/svg" width="64" height="64" viewBox="0 0 64 64">
        <circle cx="32" cy="32" r="30" fill="#22c55e"/>
        <polyline points="18,33 28,43 46,22" fill="none" stroke="#fff" stroke-width="5" stroke-linecap="round" stroke-linejoin="round"/>
      </svg>
      <p style="margin:0;color:#111;font-size:18px;font-weight:600">Experimento finalizado. Gracias por tu participación.</p>
      <p style="margin:0;color:#555;font-size:14px">Tus datos se han guardado. Puedes cerrar esta ventana.</p>
    `;
    document.body.appendChild(overlay);
  }

  function _showLoading(msg) {
    _hideLoading();
    const overlay = document.createElement('div');
    overlay.id = 'jspsych-loading-overlay';
    overlay.style.cssText = [
      'position:fixed', 'inset:0', 'z-index:9999',
      'display:flex', 'flex-direction:column',
      'align-items:center', 'justify-content:center',
      'background:' + _overlayBg, 'gap:20px',
      'font-family:sans-serif'
    ].join(';');
    overlay.innerHTML = `
      <div style="width:48px;height:48px;border:5px solid #e0e0e0;border-top-color:#555;border-radius:50%;animation:_spin 0.8s linear infinite"></div>
      <p id="jspsych-loading-msg" style="margin:0;color:#555;font-size:15px">${msg || 'Please wait…'}</p>
      <style>@keyframes _spin{to{transform:rotate(360deg)}}</style>
    `;
    document.body.appendChild(overlay);
  }

  
  // --- CAPTCHA gate (hCaptcha or reCAPTCHA v2) ---
  function _showCaptchaGate(siteKey, provider) {
    return new Promise((resolve) => {
      provider = provider || 'hcaptcha';

      // Read body background at call time to match canvas styles
      const _bgColor = (getComputedStyle(document.body).backgroundColor || '').trim();
      const _captchaBg = _bgColor && _bgColor !== 'rgba(0, 0, 0, 0)' && _bgColor !== 'transparent' ? _bgColor : '#fff';

      // Load the appropriate script once
      if (!document.getElementById('captcha-script')) {
        const s = document.createElement('script');
        s.id = 'captcha-script';
        s.async = true;
        s.defer = true;
        window._captchaReady = function() { window._captchaAPIReady = true; };
        if (provider === 'recaptcha') {
          s.src = 'https://www.google.com/recaptcha/api.js?render=explicit&onload=_captchaReady';
        } else {
          s.src = 'https://js.hcaptcha.com/1/api.js?onload=_captchaReady&render=explicit';
        }
        document.head.appendChild(s);
      }

      // Build overlay
      const overlay = document.createElement('div');
      overlay.id = 'jspsych-captcha-overlay';
      overlay.style.cssText = [
        'position:fixed', 'inset:0', 'z-index:10000',
        'display:flex', 'flex-direction:column',
        'align-items:center', 'justify-content:center',
        'background:' + _captchaBg, 'gap:24px',
        'font-family:sans-serif'
      ].join(';');
      overlay.innerHTML = `
        <p style="margin:0;color:#333;font-size:17px;font-weight:600">
          Please verify you are human
        </p>
        <div id="captcha-widget"></div>
      `;
      document.body.appendChild(overlay);

      function _renderWidget() {
        if (provider === 'recaptcha') {
          if (typeof grecaptcha === 'undefined' || !window._captchaAPIReady) {
            setTimeout(_renderWidget, 100);
            return;
          }
          grecaptcha.render('captcha-widget', {
            sitekey: siteKey,
            theme: 'light',
            callback: function(token) {
              const el = document.getElementById('jspsych-captcha-overlay');
              if (el) el.remove();
              resolve(token);
            },
            'error-callback': function() { grecaptcha.reset(); }
          });
        } else {
          // hCaptcha
          if (typeof hcaptcha === 'undefined' || !window._captchaAPIReady) {
            setTimeout(_renderWidget, 100);
            return;
          }
          hcaptcha.render('captcha-widget', {
            sitekey: siteKey,
            theme: 'light',
            callback: function(token) {
              const el = document.getElementById('jspsych-captcha-overlay');
              if (el) el.remove();
              resolve(token);
            },
            'error-callback': function() { hcaptcha.reset(); }
          });
        }
      }

      _renderWidget();
    });
  }


  (async () => {
    _setLoadingMsg('Creating session…');
    let _publicSessionState = await createSession();
    if (_publicSessionState.decision && !['resume_allowed', 'session_expired', 'session_completed'].includes(_publicSessionState.decision)) {
      throw new Error('Session cannot resume: ' + _publicSessionState.decision + '. Your pending responses are preserved.');
    }
    const effectiveBatch = _publicSessionState.configuration.batchConfig;
    const BATCH_CONFIG = { size: effectiveBatch.batchSize, useIndexedDB: effectiveBatch.useIndexedDB,
      resumeTimeoutMinutes: effectiveBatch.resumeTimeoutMinutes, currentBatchNumber: 0 };
    // Esperar e inicializar Firebase
    _setLoadingMsg('Loading resources…');
    await waitForFirebase();
    if (!window.firebase.apps.length) {
      window.firebase.initializeApp(firebaseConfig);
    }
    const db = window.firebase.database();


    function _publicRecoveryIds() {
      try { const ids = JSON.parse(localStorage.getItem(_publicStorageKeys.recoverySessions) || '[]');
        return Array.isArray(ids) ? ids.filter(id => typeof id === 'string') : []; } catch (_) { return []; }
    }
    function _showPublicExpiredNotice() {
      if (_publicSessionState.lifecycle !== 'expired') return;
      let panel = document.getElementById('expbuilder-expired-session');
      if (!panel) {
        panel = document.createElement('div'); panel.id = 'expbuilder-expired-session';
        panel.style.cssText = 'position:fixed;top:20px;left:20px;right:20px;z-index:2147483647;padding:16px;background:white;color:#222;font-family:sans-serif';
        panel.textContent = 'This session has ended. Earlier responses are being recovered and saved to their original session.';
        document.body.append(panel);
      }
      _offerNewPublicSession(panel);
    }
    function _offerNewPublicSession(panel) {
      if (_publicSessionState.lifecycle !== 'expired') return;
      const existing = panel.querySelector('[data-new-session]');
      if (existing) { existing.disabled = publicResponses.some(item => !item.persisted); return; }
      const button = document.createElement('button'); button.dataset.newSession = 'true';
      button.textContent = 'Start a new participation';
      button.disabled = publicResponses.some(item => !item.persisted);
      button.onclick = () => {
        if (publicResponses.some(item => !item.persisted)) return;
        const ids = [...new Set([..._publicRecoveryIds(), trialSessionId])];
        localStorage.setItem(_publicStorageKeys.recoverySessions, JSON.stringify(ids));
        localStorage.setItem(_publicStorageKeys.sessionId, crypto.randomUUID());
        localStorage.removeItem(_publicStorageKeys.participant);
        localStorage.removeItem(_publicStorageKeys.resumeTrial);
        sessionStorage.removeItem(_publicStorageKeys.captchaPassed);
        window.location.reload();
      };
      panel.append(document.createElement('br'), button);
    }
    async function _recoverOlderPublicSessions() {
      for (const sessionId of _publicRecoveryIds()) {
        if (sessionId === trialSessionId) continue;
        const post = async body => {
          const response = await fetch("https://us-central1-test-e4cf9.cloudfunctions.net/apiData", { method: 'POST', headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ experimentID: "679e80f6-659e-4b43-8600-bf4bca2e00b4", sessionId, ...body }) });
          if (!response.ok) throw new Error('Earlier session recovery remains pending');
          const result = await response.json();
          if (!result.success || result.experimentID !== "679e80f6-659e-4b43-8600-bf4bca2e00b4" || result.sessionId !== sessionId) throw new Error('Invalid earlier session receipt');
          return result;
        };
        const status = await post({ action: 'sessionStatus' });
        if (!['completed', 'expired'].includes(status.lifecycle)) continue;
        const rows = await TrialDB.getAll(sessionId);
        for (let offset = 0; offset < rows.length;) {
          const selected = []; let bytes = 0;
          while (offset < rows.length && selected.length < 100) {
            const row = rows[offset], length = new TextEncoder().encode(JSON.stringify(row)).byteLength + 256;
            if (selected.length && bytes + length > 900000) break;
            selected.push(row); bytes += length; offset++;
          }
          const events = await Promise.all(selected.map(_publicEventEnvelope));
          const result = await post({ action: 'recoverEvents', data: { protocolVersion: 1, events } });
          const expected = new Map(events.map(event => [event.eventId, event]));
          if (!Array.isArray(result.acknowledged) || result.acknowledged.length !== events.length) throw new Error('Invalid recovery acknowledgement');
          for (const receipt of result.acknowledged) {
            const event = expected.get(receipt.eventId);
            if (!event || event.sequence !== receipt.sequence || event.payloadHash !== receipt.payloadHash) throw new Error('Recovery acknowledgement mismatch');
            expected.delete(receipt.eventId);
          }
          await TrialDB.deleteIds(selected.map(row => row.id));
        }
        const result = await post({ action: 'sessionStatus' });
        if (result.export?.confirmed && result.export.confirmedRevision === result.export.requestedRevision) {
          localStorage.setItem(_publicStorageKeys.recoverySessions, JSON.stringify(_publicRecoveryIds().filter(id => id !== sessionId)));
        }
      }
    }


    let _publicConnected = false, _publicRuntimeReady = false, _publicReconnecting = null;
    let sessionRef = null, _publicRetryResume = () => {};
    function _publicWriterPermission() { return { ..._publicWriter }; }
    function _adoptPublicClosure(result) {
      if (['resume_required', 'session_in_use'].includes(result.decision)) {
        _publicConnected = false;
        if (_publicRuntimeReady) jsPsych.pauseExperiment();
      }
      if (!['expired', 'completed'].includes(result.lifecycle)) return false;
      _publicSessionState = { ..._publicSessionState, ...result };
      _publicConnected = false;
      if (_publicRuntimeReady) {
        publicRecoveryMode = true; publicClosing = true; jsPsych.pauseExperiment();
        setTimeout(() => publicFinishHandler(), 0);
      }
      return true;
    }
    async function _connectPublicSession(renew = false) {
      _publicConnected = false;
      if (renew) _publicSessionState = await createSession('resumeSession', true);
      if (_adoptPublicClosure(_publicSessionState)) return;
      if (_publicSessionState.decision !== 'resume_allowed') throw new Error('Session cannot resume: ' + _publicSessionState.decision);
      const connection = _publicSessionState.connection;
      _publicWriter.connectionGeneration = connection.generation;
      sessionRef = db.ref('session_connections/679e80f6-659e-4b43-8600-bf4bca2e00b4/' + trialSessionId + '/' + _publicWriter.connectionId);
      const presence = { generation: connection.generation, token: _publicWriter.writeToken,
        changedAt: window.firebase.database.ServerValue.TIMESTAMP };
      // Registration must finish before making the connection visible.
      await sessionRef.onDisconnect().set({ ...presence, connected: false });
      if (connection.phase !== 'active') await sessionRef.set({ ...presence, connected: true });
      const activated = await createSession('activateConnection');
      if (_adoptPublicClosure(activated)) return;
      if (activated.decision !== 'resume_allowed' || activated.connection?.phase !== 'active') throw new Error('Connection was not confirmed');
      _publicSessionState = activated;
      _publicConnected = true;
    }
    async function _retryPublicPresence() {
      if (publicClosing) return;
      await _connectPublicSession(true);
      if (!_publicConnected) return;
      await _drainPublicResponses();
      if (BATCH_CONFIG.useIndexedDB) await _flushPublicBatches();
      _hideLoading(); _publicRetryResume();
    }
    function _observePublicConnection() {
      _publicRuntimeReady = true;
      const resume = jsPsych.resumeExperiment.bind(jsPsych);
      let waitingToResume = false, first = true;
      jsPsych.resumeExperiment = () => {
        if (_publicConnected && !publicClosing) { waitingToResume = false; resume(); }
        else waitingToResume = true;
      };
      _publicRetryResume = () => { if (waitingToResume) jsPsych.resumeExperiment(); };
      db.ref('.info/connected').on('value', snapshot => {
        if (first) { first = false; if (snapshot.val() === true) return; }
        if (snapshot.val() !== true) {
          if (publicClosing) return;
          _publicConnected = false; jsPsych.pauseExperiment(); waitingToResume = true;
          _showLoading('Connection lost. Waiting to resume this session…');
          return;
        }
        if (publicClosing || _publicReconnecting) return;
        _publicReconnecting = _retryPublicPresence().catch(_publicPersistenceError).finally(() => { _publicReconnecting = null; });
      });
    }

    if (_publicSessionState.sessionProtocolVersion === 3) await _connectPublicSession();


    const effectiveCaptcha = _publicSessionState.configuration.captchaConfig;
    if (!['completed', 'expired'].includes(_publicSessionState.lifecycle) && effectiveCaptcha.enabled && effectiveCaptcha.siteKey
        && !sessionStorage.getItem(_publicStorageKeys.captchaPassed)) {
      const loading = document.getElementById('jspsych-loading-overlay');
      if (loading) loading.style.display = 'none';
      await _showCaptchaGate(effectiveCaptcha.siteKey, effectiveCaptcha.provider);
      sessionStorage.setItem(_publicStorageKeys.captchaPassed, '1');
      if (loading) loading.style.display = 'flex';
    }
    if (BATCH_CONFIG.useIndexedDB) await TrialDB.init();
    participantNumber = _publicSessionState.participantNumber;
    if (typeof participantNumber !== 'number' || !Number.isFinite(participantNumber)) {
      throw new Error('participantNumber not assigned');
    }
    if (BATCH_CONFIG.useIndexedDB) await TrialDB.syncManifest(_publicSessionState.receivedEvents || []);
    const _savedLocalState = BATCH_CONFIG.useIndexedDB ? await TrialDB.getState() : null;
    const _serverSequence = _publicSessionState.resumeCheckpointSequence ?? -1;
    const _backedCheckpoint = _savedLocalState?.checkpoint && (_savedLocalState.checkpointSequence ?? -1) >= _serverSequence
      ? _savedLocalState.checkpoint : _publicSessionState.resumeCheckpoint;
    let _cachedCheckpoint = null;
    try { _cachedCheckpoint = JSON.parse(localStorage.getItem(_publicStorageKeys.resumeTrial) || 'null'); } catch (_) {}
    const _canKeepStartCursor = _backedCheckpoint && _cachedCheckpoint
      && _canonicalPublicEvent(_cachedCheckpoint.completed) === _canonicalPublicEvent(_backedCheckpoint.completed);
    if (['completed', 'expired'].includes(_publicSessionState.lifecycle) || !_backedCheckpoint) {
      localStorage.removeItem(_publicStorageKeys.resumeTrial);
    } else if (!_canKeepStartCursor) {
      localStorage.setItem(_publicStorageKeys.resumeTrial, JSON.stringify(_backedCheckpoint));
    }

    const resumeRaw = localStorage.getItem("expbuilder:public:679e80f6-659e-4b43-8600-bf4bca2e00b4:resume-trial");
    const resumeRouteDecision = isResuming && resumeRaw ? _resolveResumeBranch(resumeRaw) : null;
    if (isResuming && resumeRaw && !resumeRouteDecision) throw new Error('The saved navigation checkpoint is invalid');
  

    // If session name has counter token, generate final name now that participantNumber is known
    if (_sessionNameHasDynamic() && typeof participantNumber === 'number' && !isNaN(participantNumber)) {
      const _finalName = _generateSessionName(participantNumber);
      if (_finalName) {
        // Session IDs are durable identities. The generated name is display metadata.
        _updateSessionName(trialSessionId, _finalName);
      }
    }

    // Guardar sessionId y participantNumber en localStorage para futuras retomas
    localStorage.setItem(_publicStorageKeys.sessionId, trialSessionId);
    localStorage.setItem(_publicStorageKeys.participant, participantNumber.toString());

    if (typeof participantNumber !== "number" || isNaN(participantNumber)) {
      alert("The participant number is not assigned. Please, wait.");
      throw new Error("participantNumber not assigned");
    }
    
    const evaluateCondition = window.ExpBuilderBranching.evaluateCondition;

    if (resumeRouteDecision !== null) {
      window.ExpBuilderNavigation.activateResume(resumeRouteDecision);
      window.ExpBuilderRuntime?.emit('resume-route-activated', resumeRouteDecision);
    }
  

    _hideLoading();

    // --- Recruitment platform URL params (using URLSearchParams - available before initJsPsych) ---
    const _urlParams = new URLSearchParams(window.location.search);
    const _prolificPID = _urlParams.get('PROLIFIC_PID');
    const _prolificStudyID = _urlParams.get('STUDY_ID');
    const _prolificSessionID = _urlParams.get('SESSION_ID');
    const _mturkWorkerID = _urlParams.get('workerId');
    const _mturkAssignmentID = _urlParams.get('assignmentId');
    const _mturkHitID = _urlParams.get('hitId');
    const _mturkTurkSubmitTo = _urlParams.get('turkSubmitTo');
    const _mturkIsPreview = _mturkAssignmentID === 'ASSIGNMENT_ID_NOT_AVAILABLE';

    const effectiveRecruitment = _publicSessionState.configuration.recruitmentConfig;
    // MTurk preview mode: block experiment from starting
    if (effectiveRecruitment.platform === 'mturk' && _mturkIsPreview) {
      document.getElementById('jspsych-container').innerHTML =
        '<div style="padding:40px;text-align:center;font-family:sans-serif">' +
        '<h2>Preview</h2>' +
        '<p>Accept the HIT to start the experiment.</p>' +
        '</div>';
      return;
    }

    const pendingBatchSaves = [];

    let publicBatchTail = Promise.resolve();
    async function sendBatchConcatenated(records, batchNumber) {
      if (!records.length) return;
      const events = await Promise.all(records.map(_publicEventEnvelope));
      const batchPromise = (async () => {
        const response = await fetch("https://us-central1-test-e4cf9.cloudfunctions.net/apiData", {
          method: 'POST', headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ action: publicRecoveryMode ? 'recoverEvents' : 'appendEvents', experimentID: "679e80f6-659e-4b43-8600-bf4bca2e00b4",
            sessionId: trialSessionId, ...(typeof _publicWriterPermission === 'function' ? _publicWriterPermission() : {}), data: { protocolVersion: 1, events }, batchNumber })
        });
        if (!response.ok) {
          const failure = await response.json().catch(() => ({}));
          if (typeof _adoptPublicClosure === 'function') _adoptPublicClosure(failure);
          throw new Error(failure.message || 'Batch upload was not confirmed');
        }
        const result = await response.json();
        const expected = new Map(events.map(event => [event.eventId, event]));
        if (result?.success !== true || result.experimentID !== "679e80f6-659e-4b43-8600-bf4bca2e00b4"
            || result.sessionId !== trialSessionId || !Array.isArray(result.acknowledged)
            || result.acknowledged.length !== events.length) throw new Error('Invalid batch acknowledgement');
        for (const item of result.acknowledged) {
          const event = expected.get(item.eventId);
          if (!event || item.sequence !== event.sequence || item.payloadHash !== event.payloadHash) {
            throw new Error('Batch acknowledgement does not match saved events');
          }
          expected.delete(item.eventId);
        }
      })();
      pendingBatchSaves.push(batchPromise);
      try { await batchPromise; }
      finally { pendingBatchSaves.splice(pendingBatchSaves.indexOf(batchPromise), 1); }
    }
    function _flushPublicBatches(force = false) {
      const operation = publicBatchTail.then(async () => {
        const size = BATCH_CONFIG.size;
        if (size <= 0 && !force) return;
        while (await TrialDB.count() >= (force ? 1 : size)) {
          const selected = await TrialDB.getN(size > 0 ? size : 100);
          let offset = 0;
          while (offset < selected.length) {
            const batch = [];
            let bytes = 0;
            while (offset < selected.length && batch.length < 100) {
              const record = selected[offset];
              const length = new TextEncoder().encode(JSON.stringify({ payload: record.payload, checkpoint: record.checkpoint })).byteLength + 256;
              if (batch.length && bytes + length > 900000) break;
              batch.push(record); bytes += length; offset++;
            }
            await sendBatchConcatenated(batch, ++BATCH_CONFIG.currentBatchNumber);
            await TrialDB.deleteIds(batch.map(record => record.id));
          }
        }
      });
      publicBatchTail = operation.catch(() => {});
      return operation;
    }


    const publicResponses = [];
    let publicResponseTail = Promise.resolve();
    let publicClosing = false;
    let publicFinishHandler;
    let publicOwnsPause = false;
    let publicPreparationError = null;
    let publicExportRetryRequested = false;
    let publicFinishInFlight = null;
    let publicFinished = false;
    let publicRecoveryMode = ['completed', 'expired'].includes(_publicSessionState.lifecycle);
    const publicManifest = new Map((_publicSessionState.receivedEvents || []).map(event => [event.sequence, event]));
    let publicDirectSequence = Math.max(-1, ...publicManifest.keys()) + 1;
    const publicPersistenceReady = BATCH_CONFIG.useIndexedDB
      ? TrialDB.syncManifest(_publicSessionState.receivedEvents || []) : Promise.resolve();

    function _mirrorPublicCheckpoint(checkpoint) {
      if (!checkpoint) return;
      try { localStorage.setItem(_publicStorageKeys.resumeTrial, JSON.stringify(checkpoint)); }
      catch (error) { console.error('Cannot mirror saved checkpoint:', error); }
    }
    function _resumePublicAfterBackup() {
      if (!publicOwnsPause || publicClosing || publicResponses.some(item => !item.persisted)
          || window.ExpBuilderNavigation.isTransitionPending()) return;
      publicOwnsPause = false;
      jsPsych.resumeExperiment();
    }
    function _publicPersistenceError(error) {
      console.error('Error saving trial data:', error);
      window.ExpBuilderRuntime?.reportError(error, { source: 'public-persistence' });
      _setLoadingMsg('Data could not be confirmed. Keep this page open and retry saving.');
      const existingPanel = document.getElementById('expbuilder-retry-save');
      if (existingPanel) {
        if (typeof _showPublicExpiredNotice === 'function') _showPublicExpiredNotice();
        return;
      }
      const panel = document.createElement('div');
      panel.id = 'expbuilder-retry-save';
      panel.style.cssText = 'position:fixed;bottom:20px;left:20px;right:20px;z-index:2147483647;padding:16px;background:white;color:#222;box-shadow:0 2px 12px #888;font-family:sans-serif';
      panel.append('Data could not be confirmed. Keep this page open. Retry saving or contact the study team. ');
      const button = document.createElement('button'); button.textContent = 'Retry saving';
      button.onclick = async () => {
        button.disabled = true;
        try {
          if (typeof _publicConnected !== 'undefined' && !_publicConnected && !publicClosing) await _retryPublicPresence();
          await _drainPublicResponses();
          if (publicClosing) { publicExportRetryRequested = true; await publicFinishHandler(); }
          else { panel.remove(); _resumePublicAfterBackup(); }
        } catch (failure) { console.error('Retry failed:', failure); }
        finally { button.disabled = false; }
      };
      panel.append(button);
      if (typeof _showPublicExpiredNotice === 'function') _showPublicExpiredNotice();
      document.body.append(panel);
    }
    function _drainPublicResponses() {
      const operation = publicResponseTail.then(async () => {
        if (publicPreparationError) throw publicPreparationError;
        await publicPersistenceReady;
        for (const item of publicResponses) {
          if (item.persisted) continue;
          if (BATCH_CONFIG.useIndexedDB) {
            item.record = await TrialDB.add(item.data, item.checkpoint);
          } else {
            if (!item.record) {
              item.record = { eventId: _publicEventId(), sequence: publicDirectSequence++, payload: JSON.parse(JSON.stringify(item.data)) };
              item.record.checkpoint = _bindPublicCheckpoint(item.checkpoint, item.record.eventId, item.record.sequence);
            }
            await sendBatchConcatenated([item.record], ++BATCH_CONFIG.currentBatchNumber);
          }
          const envelope = await _publicEventEnvelope(item.record);
          publicManifest.set(envelope.sequence, { eventId: envelope.eventId,
            sequence: envelope.sequence, payloadHash: envelope.payloadHash });
          item.persisted = true;
          _mirrorPublicCheckpoint(item.record.checkpoint);
          if (!publicRecoveryMode) window.ExpBuilderNavigation.onTrialPersisted(item.data);
          item.data = null; item.record = null;
          if (typeof _showPublicExpiredNotice === 'function') _showPublicExpiredNotice();
        }
      });
      publicResponseTail = operation.catch(() => {});
      return operation;
    }
    function _persistPublicResponse(data, checkpoint) {
      publicResponses.push({ data: JSON.parse(JSON.stringify(data)), checkpoint, persisted: false, record: null });
      return _drainPublicResponses();
    }


    async function _publicExportStatus(action = 'sessionStatus') {
      const response = await fetch("https://us-central1-test-e4cf9.cloudfunctions.net/apiData", { method: 'POST', headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ action, experimentID: "679e80f6-659e-4b43-8600-bf4bca2e00b4", sessionId: trialSessionId }) });
      if (!response.ok) throw new Error('Export status could not be checked');
      return response.json();
    }
    async function _waitForPublicExport(result, expected, recovery = false) {
      const deadline = Date.now() + 600000;
      let delay = 750;
      while (true) {
        if (result?.success !== true || result.experimentID !== "679e80f6-659e-4b43-8600-bf4bca2e00b4" || result.sessionId !== trialSessionId) {
          throw new Error('Invalid export status identity');
        }
        const receipt = recovery ? result.export : result.completion;
        if (!receipt) throw new Error('Missing export receipt');
        if (!recovery && Object.keys(expected).some(key => receipt[key] !== expected[key])) {
          throw new Error('Completion receipt differs from the expected responses');
        }
        if (receipt.confirmed === true) {
          if (recovery && (receipt.eventCount !== expected.expectedEventCount || receipt.eventsHash !== expected.eventsHash
              || receipt.confirmedRevision !== receipt.requestedRevision)) throw new Error('Recovery receipt does not confirm all pending responses');
          publicExportRetryRequested = false;
          return receipt;
        }
        if (publicExportRetryRequested) {
          publicExportRetryRequested = false;
          result = await _publicExportStatus('retryExport');
          continue;
        }
        if (!result.export?.status || result.export.status === 'needs_attention') throw new Error('Storage export needs a retry or support');
        if (Date.now() >= deadline) throw new Error('Storage export is still pending; retry checking its status');
        _setLoadingMsg('Saving your data…');
        await new Promise(resolve => setTimeout(resolve, delay));
        result = await _publicExportStatus(); delay = Math.min(5000, delay * 1.5);
      }
    }
    function _showPublicRecoveryComplete() {
      _hideLoading?.();
      document.getElementById('expbuilder-expired-session')?.remove();
      const panel = document.createElement('div');
      panel.style.cssText = 'padding:40px;text-align:center;font-family:sans-serif';
      panel.textContent = 'This session has ended. The available responses have been saved.';
      if (typeof _offerNewPublicSession === 'function') _offerNewPublicSession(panel);
      (document.getElementById('jspsych-container') || document.body).replaceChildren(panel);
    }


    async function _completePublicSession() {
      await window.ExpBuilderPersistence.whenIdle();
      await _drainPublicResponses();
      if (BATCH_CONFIG.useIndexedDB) await _flushPublicBatches(true);
      await publicBatchTail;
      const generation = publicResponses.length;
      const saved = BATCH_CONFIG.useIndexedDB ? (await TrialDB.getState()).events : [...publicManifest.values()];
      const events = saved.map(({ eventId, sequence, payloadHash }) => ({ eventId, sequence, payloadHash }))
        .sort((a, b) => a.sequence - b.sequence);
      if (events.some((event, index) => event.sequence !== index)) throw new Error('The expected event set has missing responses');
      const expected = { expectedEventCount: events.length, expectedLastSequence: events.length - 1,
        eventsHash: await _publicHash(events) };
      if (publicRecoveryMode) return _waitForPublicExport(await _publicExportStatus(), expected, true);
      const response = await fetch("https://us-central1-test-e4cf9.cloudfunctions.net/apiData", {
        method: 'POST', headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ action: 'completeSession', experimentID: "679e80f6-659e-4b43-8600-bf4bca2e00b4", sessionId: trialSessionId, ...(typeof _publicWriterPermission === 'function' ? _publicWriterPermission() : {}), ...expected })
      });
      if (!response.ok) {
        const failure = await response.json().catch(() => ({}));
        if (typeof _adoptPublicClosure === 'function') _adoptPublicClosure(failure);
        throw new Error(failure.message || 'Completion was not confirmed');
      }
      const receipt = await _waitForPublicExport(await response.json(), expected);
      if (publicResponses.length !== generation) throw new Error('New responses arrived during completion');
      return receipt;
    }


    // Clean up stale jsPsych wrappers from previous runs (prevents stacking on restarts)
    document.querySelectorAll('.jspsych-content-wrapper').forEach(el => el.remove());

    // __INIT_JSPSYCH_START__
    const jsPsych = initJsPsych({
      


      on_trial_start: function(trial) {
        window.ExpBuilderNavigation.checkpointTrialStart(trial?.data ?? {});
        const lastTrialData = jsPsych.data.get()
        if (lastTrialData && trial.data) {
        trial.data.prev_response = lastTrialData.response;
        }
      },

      

      on_data_update: async function (data) {
        const persistenceToken = window.ExpBuilderPersistence.start();
        if (!window.ExpBuilderNavigation.isTransitionPending()) {
          jsPsych.pauseExperiment();
          publicOwnsPause = true;
        }
        let backed = false;
        let queued = false;
        try {
          data.clientTimestamp = Date.now();
          data.sessionId = trialSessionId;
          data.experimentID = "679e80f6-659e-4b43-8600-bf4bca2e00b4";
          const checkpoint = data.builder_id !== undefined && data.builder_id !== null
            ? _createResumeCheckpoint(data) : null;
          if (data.trial_index === 0 && _publicSessionState.sessionProtocolVersion !== 3) {
            sessionRef.update({ state: 'in-progress', lastUpdate: window.firebase.database.ServerValue.TIMESTAMP })
              .catch(error => console.error('Error updating state:', error));
          }
          const persistence = _persistPublicResponse(data, checkpoint);
          queued = true;
          await persistence;
          backed = true;
          
        } catch (error) {
          if (!queued) publicPreparationError = error;
          _publicPersistenceError(error);
        } finally {
          window.ExpBuilderPersistence.finish(persistenceToken);
          if (backed) _resumePublicAfterBackup();
        }
        if (backed && BATCH_CONFIG.useIndexedDB && BATCH_CONFIG.size > 0) {
          try { await _flushPublicBatches(); }
          catch (error) {
            console.error('Batch retained for retry:', error);
            window.ExpBuilderRuntime?.reportError(error, { source: 'public-batch' });
          }
        }
      },

      on_finish: publicFinishHandler = async function() {
        if (publicFinished) return;
        if (publicFinishInFlight) return publicFinishInFlight;
        publicFinishInFlight = (async () => {
        if (window.ExpBuilderNavigation.isTransitionPending()) {
          window.ExpBuilderRuntime?.emit(
            'experiment-finish-suppressed',
            { reason: 'branching' }
          );
          return;
        }
        publicClosing = true;
        _showLoading('Saving your data…');
        if (typeof _showPublicExpiredNotice === 'function') _showPublicExpiredNotice();
        await new Promise(resolve => setTimeout(resolve, 0));
        try {
          await _completePublicSession();
        } catch (error) {
          _publicPersistenceError(error);
          return;
        }

        if (_publicSessionState.lifecycle === 'expired') {
          document.getElementById('expbuilder-retry-save')?.remove();
          window.ExpBuilderNavigation.clearTransientState();
          _showPublicRecoveryComplete(); publicFinished = true;
          return;
        }
        _setLoadingMsg('Finishing up…');
        
        try {
          if (_publicSessionState.sessionProtocolVersion !== 3) await sessionRef.update({
            connected: false,
            finished: true,
            needsFinalization: false,
            sessionProtocolVersion: 2,
            finalizationProcessed: true,
            state: 'completed',
            finishedAt: window.firebase.database.ServerValue.TIMESTAMP,
            lastUpdate: window.firebase.database.ServerValue.TIMESTAMP
          });
          // Cancel only after the durable completed state was confirmed.
          await sessionRef?.onDisconnect().cancel();
        } catch (error) {
          _publicPersistenceError(error);
          return;
        }

        document.getElementById('expbuilder-retry-save')?.remove();

        window.ExpBuilderNavigation.clearTransientState();
        localStorage.removeItem(_publicStorageKeys.sessionId);
        localStorage.removeItem(_publicStorageKeys.participant);
        sessionStorage.removeItem(_publicStorageKeys.captchaPassed);

        publicFinished = true;
        // --- Recruitment platform redirect ---
        const recruitment = _publicSessionState.configuration.recruitmentConfig;
        if (recruitment.platform === 'prolific') {
        if (_prolificPID && recruitment.prolificCompletionCode) {
          _setLoadingMsg('Redirecting to Prolific…');
          await new Promise(r => setTimeout(r, 300));
          window.location.href = 'https://app.prolific.com/submissions/complete?cc=' + encodeURIComponent(recruitment.prolificCompletionCode);
        } else {
          // No Prolific URL params — testing mode or direct access
          _showSuccess();
        }
        } else if (recruitment.platform === 'mturk') {
        if (_mturkTurkSubmitTo && _mturkAssignmentID && !_mturkIsPreview) {
          _setLoadingMsg('Submitting to MTurk…');
          const _mturkForm = document.createElement('form');
          _mturkForm.method = 'POST';
          _mturkForm.action = _mturkTurkSubmitTo + '/mturk/externalSubmit';
          _mturkForm.innerHTML = '<input name="assignmentId" value="' + _mturkAssignmentID + '">';
          document.body.appendChild(_mturkForm);
          _mturkForm.submit();
        } else {
          _showSuccess();
        }
        } else {
          _showSuccess();
        }
        })();
        try { await publicFinishInFlight; } finally { publicFinishInFlight = null; }
      }
    });
    // __INIT_JSPSYCH_END__

    // Uncomment to see the json results after finishing a session experiment
    // jsPsych.data.displayData('csv');

    if (['prolific', 'mturk'].includes(_publicSessionState.configuration.recruitmentConfig.platform)) {
    // Add platform IDs to all trials automatically (after initJsPsych)
    jsPsych.data.addProperties({
      prolific_pid: _prolificPID || "",
      prolific_study_id: _prolificStudyID || "",
      prolific_session_id: _prolificSessionID || "",
      mturk_worker_id: _mturkWorkerID || "",
      mturk_assignment_id: _mturkAssignmentID || "",
      mturk_hit_id: _mturkHitID || "",
    });
    }

    if (typeof _recoverOlderPublicSessions === 'function') _recoverOlderPublicSessions().catch(error => {
      console.error('Earlier responses retained for recovery:', error);
      const notice = document.createElement('p'); notice.textContent = 'Earlier session responses are still pending recovery. Keep this browser data and contact the study team if this persists.';
      document.body.append(notice);
    });
    if (_publicSessionState.sessionProtocolVersion === 3 && !['completed', 'expired'].includes(_publicSessionState.lifecycle)) {
      await _connectPublicSession();
      _observePublicConnection();
    }
    if (['completed', 'expired'].includes(_publicSessionState.lifecycle)) {
      await publicFinishHandler();
    } else {
      

    const flankerFeedbackStorageKey = 'flanker:feedback:' + trialSessionId;
    let flankerLastPractice = null;
    function flankerScore(data, block) {
      const image = String(data.ImageComponent_1_stimulus || '');
      const match = /(?:^|\/)flanker_(congruent|incongruent)_(left|right)\.png$/.exec(image);
      if (!match) throw new Error('Estímulo Flanker no reconocido: ' + image);
      const key = match[2] === 'left' ? 'x' : 'm';
      const response = String(data.KeyboardResponseComponent_1_response ?? '').toLowerCase();
      const correct = response === key;
      Object.assign(data, { phase: block === 0 ? 'practice' : 'experimental', block,
        stimulus: image, congruency: match[1], target_direction: match[2],
        correct_key: key, response, correct, KeyboardResponseComponent_1_correct: correct });
      if (block === 0) {
        flankerLastPractice = {correct, stimulus: image, response};
        try { localStorage.setItem(flankerFeedbackStorageKey, JSON.stringify(flankerLastPractice)); } catch (_) {}
      }
    }
    function flankerFeedbackComponents(base) {
      let result = flankerLastPractice;
      if (!result) { try { result = JSON.parse(localStorage.getItem(flankerFeedbackStorageKey) || 'null'); } catch (_) {} }
      const correct = result?.correct;
      const text = correct === true ? 'Correcto' : correct === false ? 'Incorrecto' : 'Respuesta registrada';
      const color = correct === true ? '#22c55e' : correct === false ? '#ef4444' : '#000000';
      return base.map(c => c.type === 'TextComponent' ? {...c, text, font_color: color} : {...c});
    }
window.ExpBuilderExecutionAddresses = Object.freeze(
  {"version":3,"revision":"2026-12-08T23:12:14.000Z","nextBySource":{"1796695426138":"1796698610862","1796698610862":"1796698974633","1796698974633":"1796757345547","1796757345547":"1796757839376","1796762837701":"1796763405566","1796766383738":"1796766502447","1796767088184":"1796767166545","1796767918690":"1796768030279","1796757839376":"1796759873800","1796759873800":"1796760204692","1796760204692":"1796762518305","1796762518305":"1796762837701","1796763405566":"1796764095346","1796764095346":"1796764634712","1796764634712":"1796766383738","1796766502447":"1796766920124","1796766920124":"1796767034347","1796767034347":"1796767088184","1796767166545":"1796767750224","1796767750224":"1796767819535","1796767819535":"1796767918690","1796768030279":"1796771349449","1796771349449":"1796771390832","1796771390832":"1796771423939"},"addressesByTarget":{"1796695426138":{"targetId":1796695426138,"targetKind":"trial","targetOwnerId":null,"enterLoopIds":[]},"1796698610862":{"targetId":1796698610862,"targetKind":"trial","targetOwnerId":null,"enterLoopIds":[]},"1796698974633":{"targetId":1796698974633,"targetKind":"trial","targetOwnerId":null,"enterLoopIds":[]},"1796698981799":{"targetId":1796698981799,"targetKind":"trial","targetOwnerId":null,"enterLoopIds":[]},"1796757345547":{"targetId":1796757345547,"targetKind":"trial","targetOwnerId":null,"enterLoopIds":[]},"loop_1796757848564":{"targetId":"loop_1796757848564","targetKind":"loop","targetOwnerId":null,"enterLoopIds":[]},"1796762837701":{"targetId":1796762837701,"targetKind":"trial","targetOwnerId":null,"enterLoopIds":[]},"loop_1796763413792":{"targetId":"loop_1796763413792","targetKind":"loop","targetOwnerId":null,"enterLoopIds":[]},"1796766383738":{"targetId":1796766383738,"targetKind":"trial","targetOwnerId":null,"enterLoopIds":[]},"loop_1796766530661":{"targetId":"loop_1796766530661","targetKind":"loop","targetOwnerId":null,"enterLoopIds":[]},"1796767088184":{"targetId":1796767088184,"targetKind":"trial","targetOwnerId":null,"enterLoopIds":[]},"loop_1796767177318":{"targetId":"loop_1796767177318","targetKind":"loop","targetOwnerId":null,"enterLoopIds":[]},"1796767918690":{"targetId":1796767918690,"targetKind":"trial","targetOwnerId":null,"enterLoopIds":[]},"loop_1796771280563":{"targetId":"loop_1796771280563","targetKind":"loop","targetOwnerId":null,"enterLoopIds":[]},"1796771423939":{"targetId":1796771423939,"targetKind":"trial","targetOwnerId":null,"enterLoopIds":[]},"1796757839376":{"targetId":1796757839376,"targetKind":"trial","targetOwnerId":"loop_1796757848564","enterLoopIds":["loop_1796757848564"]},"1796759873800":{"targetId":1796759873800,"targetKind":"trial","targetOwnerId":"loop_1796757848564","enterLoopIds":["loop_1796757848564"]},"1796760204692":{"targetId":1796760204692,"targetKind":"trial","targetOwnerId":"loop_1796757848564","enterLoopIds":["loop_1796757848564"]},"1796762518305":{"targetId":1796762518305,"targetKind":"trial","targetOwnerId":"loop_1796757848564","enterLoopIds":["loop_1796757848564"]},"1796763405566":{"targetId":1796763405566,"targetKind":"trial","targetOwnerId":"loop_1796763413792","enterLoopIds":["loop_1796763413792"]},"1796764095346":{"targetId":1796764095346,"targetKind":"trial","targetOwnerId":"loop_1796763413792","enterLoopIds":["loop_1796763413792"]},"1796764634712":{"targetId":1796764634712,"targetKind":"trial","targetOwnerId":"loop_1796763413792","enterLoopIds":["loop_1796763413792"]},"1796766502447":{"targetId":1796766502447,"targetKind":"trial","targetOwnerId":"loop_1796766530661","enterLoopIds":["loop_1796766530661"]},"1796766920124":{"targetId":1796766920124,"targetKind":"trial","targetOwnerId":"loop_1796766530661","enterLoopIds":["loop_1796766530661"]},"1796767034347":{"targetId":1796767034347,"targetKind":"trial","targetOwnerId":"loop_1796766530661","enterLoopIds":["loop_1796766530661"]},"1796767166545":{"targetId":1796767166545,"targetKind":"trial","targetOwnerId":"loop_1796767177318","enterLoopIds":["loop_1796767177318"]},"1796767750224":{"targetId":1796767750224,"targetKind":"trial","targetOwnerId":"loop_1796767177318","enterLoopIds":["loop_1796767177318"]},"1796767819535":{"targetId":1796767819535,"targetKind":"trial","targetOwnerId":"loop_1796767177318","enterLoopIds":["loop_1796767177318"]},"1796768030279":{"targetId":1796768030279,"targetKind":"trial","targetOwnerId":"loop_1796771280563","enterLoopIds":["loop_1796771280563"]},"1796771349449":{"targetId":1796771349449,"targetKind":"trial","targetOwnerId":"loop_1796771280563","enterLoopIds":["loop_1796771280563"]},"1796771390832":{"targetId":1796771390832,"targetKind":"trial","targetOwnerId":"loop_1796771280563","enterLoopIds":["loop_1796771280563"]}},"entries":{"root":"1796695426138","loop_1796757848564":"1796757839376","loop_1796763413792":"1796763405566","loop_1796766530661":"1796766502447","loop_1796767177318":"1796767166545","loop_1796771280563":"1796768030279"},"loopContinuations":{"loop_1796757848564":null,"loop_1796763413792":null,"loop_1796766530661":null,"loop_1796767177318":null,"loop_1796771280563":null},"scopes":{"root":["1796695426138","1796698610862","1796698974633","1796698981799","1796757345547","loop_1796757848564","1796762837701","loop_1796763413792","1796766383738","loop_1796766530661","1796767088184","loop_1796767177318","1796767918690","loop_1796771280563","1796771423939"],"loop_1796757848564":["1796757839376","1796759873800","1796760204692","1796762518305"],"loop_1796763413792":["1796763405566","1796764095346","1796764634712"],"loop_1796766530661":["1796766502447","1796766920124","1796767034347"],"loop_1796767177318":["1796767166545","1796767750224","1796767819535"],"loop_1796771280563":["1796768030279","1796771349449","1796771390832"]},"allScopes":{"root":["1796695426138","1796698610862","1796698974633","1796698981799","1796757345547","loop_1796757848564","1796762837701","loop_1796763413792","1796766383738","loop_1796766530661","1796767088184","loop_1796767177318","1796767918690","loop_1796771280563","1796771423939"],"loop_1796757848564":["1796757839376","1796759873800","1796760204692","1796762518305"],"loop_1796763413792":["1796763405566","1796764095346","1796764634712"],"loop_1796766530661":["1796766502447","1796766920124","1796767034347"],"loop_1796767177318":["1796767166545","1796767750224","1796767819535"],"loop_1796771280563":["1796768030279","1796771349449","1796771390832"]}}
);

const timeline = [];

    const globalPreload = {
      type: jsPsychPreload,
      images: ["img/flanker_congruent_left.png","img/flanker_congruent_right.png","img/flanker_incongruent_left.png","img/flanker_incongruent_right.png","img/logo_depi.jpeg","img/logo_psicologia.jpeg","img/logo_unam.jpeg"],
      audio: [],
      video: [],
      continue_after_error: false
    };
    timeline.push(globalPreload);

    timeline.push({
      type: jsPsychFullscreen,
      fullscreen_mode: true,
      conditional_function: function() { return !document.fullscreenElement; }
    });


const test_stimuli_Bienvenida = [{components: [{ type: "ImageComponent", coordinates: {"x":0,"y":56.1342872491}, width: 9.42010329924, height: 8.82335467395, zIndex: 1, stimulus: "img/logo_depi.jpeg", name: "ImageComponent_1" }, { type: "ImageComponent", coordinates: {"x":30.1601692578,"y":54.8239202159}, width: 8.90744390688, height: 8.39636105976, zIndex: 2, stimulus: "img/logo_psicologia.jpeg", name: "ImageComponent_2" }, { type: "ImageComponent", coordinates: {"x":-33.2741288899,"y":55.3756665594}, width: 6.72347544605, height: 9.25987636282, zIndex: 3, stimulus: "img/logo_unam.jpeg", name: "ImageComponent_3" }, { type: "HtmlComponent", coordinates: {"x":0,"y":0}, zIndex: 4, stimulus: "<p id=\"izp1\" style=\"box-sizing: border-box; line-height: 40px; font-size: 40px;\"></p><p id=\"iwjs\" style=\"box-sizing: border-box; text-align: center; font-size: 30px;\"><strong id=\"iaxo\" style=\"box-sizing: border-box; font-size: 45px; line-height: 50px;\">¡Bienvenido!</strong></p><p id=\"iius\" style=\"box-sizing: border-box; text-align: center; font-size: 20px;\"></p><p id=\"iiu7\" style=\"box-sizing: border-box; text-align: center; font-size: 35px; line-height: 50px;\">Los responsables de este proyecto de investigación</p><p id=\"if0qh\" style=\"box-sizing: border-box; text-align: center;\"><strong id=\"ioqh4\" style=\"box-sizing: border-box; font-size: 45px; line-height: 50px;\">¡AGRADECEN TU PARTICIPACIÓN!</strong></p><div id=\"iij09\" style=\"box-sizing: border-box; text-align: center; font-size: 35px; line-height: 50px;\">Andrés Pacheco Fabián<br id=\"invjp\" style=\"box-sizing: border-box;\">Dr. Armando Quetzalcóatl Angulo Chavira<br id=\"idwmk\" style=\"box-sizing: border-box;\">Universidad Nacional Autónoma de México</div><p id=\"i1ji5\" style=\"box-sizing: border-box;\"></p>", name: "HtmlComponent_1" }],
response_components: [{ type: "ButtonResponseComponent", coordinates: {"x":0,"y":-50}, zIndex: 5, choices: ["Iniciar"], button_color: "#ffffff", button_text_color: "#000000", button_border_radius: 10, button_border_color: "#000000", button_border_width: 3, button_padding: "6px 14px", name: "ButtonResponseComponent_1", _button_font_size_runtime_vw: 1.5625, component_id: "ButtonResponseComponent-1796698117242" }]}];
    const Bienvenida_timeline = {
    type: DynamicPlugin, components: jsPsych.timelineVariable("components"),
response_components: jsPsych.timelineVariable("response_components"),

data: {
    rt: "rt",
    trial_id: 1796695426138,
    builder_id: 1796695426138,
    trial_name: "Bienvenida",
    
    branches: [1796698610862],
    branchConditions: [],
    defaultNextTrialId: 1796698610862,
  },
    
    on_start: function(trial) {
      // Then apply custom parameters from branching conditions (higher priority)
      const branchParameters = window.ExpBuilderNavigation?.takeParameters(trial.data?.builder_id ?? trial.data?.trial_id);

      if (branchParameters && typeof branchParameters === 'object') {
        Object.entries(branchParameters).forEach(([key, param]) => {
          if (param && param.source !== 'none') {
            // Parse key to check if it's a nested survey question
            const parts = key.split('::');
            
            if (parts.length === 4) {
              // Format: fieldType::componentName::survey_json::questionName
              const [fieldType, componentName, propName, questionName] = parts;
              
              if (fieldType && componentName && propName === 'survey_json' && questionName) {
                // Find the component by name in the field array
                const fieldArray = trial[fieldType];
                if (Array.isArray(fieldArray)) {
                  const compIndex = fieldArray.findIndex(c => c.name === componentName);
                  if (compIndex !== -1 && fieldArray[compIndex].survey_json) {
                    // Survey questions can live in a root "elements" array or
                    // inside "pages"; survey-core ignores page questions when
                    // both exist.
                    const findSurveyQuestion = (surveyJson, questionName) => {
                      if (!surveyJson) return undefined;
                      const lists = [];
                      if (Array.isArray(surveyJson.pages)) {
                        for (const page of surveyJson.pages) {
                          if (Array.isArray(page && page.elements)) lists.push(page.elements);
                        }
                      }
                      if (Array.isArray(surveyJson.elements)) lists.push(surveyJson.elements);
                      for (const list of lists) {
                        const found = list.find((item) => item && item.name === questionName);
                        if (found) return found;
                      }
                      return undefined;
                    };
                    const question = findSurveyQuestion(fieldArray[compIndex].survey_json, questionName);
                    
                    if (question) {
                      // Apply the override value (from typed or csv)
                      let valueToSet;
                      if (param.source === 'typed') {
                        valueToSet = String(param.value); // Convert to string for SurveyJS
                      } else if (param.source === 'csv') {
                        valueToSet = String(trial[param.value]); // Get from CSV column and convert to string
                      }
                      
                      if (valueToSet !== undefined && valueToSet !== null) {
                        question.defaultValue = valueToSet;
                      }
                    }
                  }
                }
              }
            } else if (parts.length === 3) {
              // Format: fieldType::componentName::property (for DynamicPlugin components)
              const [fieldType, componentName, propName] = parts;
              
              if (fieldType && componentName && propName) {
                // Find the component by name in the field array
                const fieldArray = trial[fieldType];
                if (Array.isArray(fieldArray)) {
                  const compIndex = fieldArray.findIndex(c => c.name === componentName);
                  if (compIndex !== -1) {
                    // Apply the override value (from typed or csv)
                    let valueToSet;
                    if (param.source === 'typed') {
                      valueToSet = param.value;
                    } else if (param.source === 'csv') {
                      valueToSet = trial[param.value];
                    }
                    
                    if (valueToSet !== undefined && valueToSet !== null) {
                      fieldArray[compIndex][propName] = valueToSet;
                    }
                  }
                }
              }
            } else {
              // Normal parameter (not nested survey question)
              if (param.source === 'typed' && param.value !== undefined && param.value !== null) {
                trial[key] = param.value;
              } else if (param.source === 'csv' && param.value !== undefined && param.value !== null) {
                trial[key] = trial[param.value];
              }
            }
          }
        });
      }
      
    },
    
    on_finish: function(data) {
    
    
      const branchDecision = window.ExpBuilderBranching.decide(
        data, [1796698610862], [], 1796698610862
      );
      window.ExpBuilderNavigation?.requestBranch(data, branchDecision);
  
  },};
    const Bienvenida_procedure = {
    timeline: 
    [Bienvenida_timeline],
    timeline_variables: test_stimuli_Bienvenida,
    };
    timeline.push(Bienvenida_procedure);
  
window.ExpBuilderNavigation?.registerTrial(1796695426138, Bienvenida_procedure);


const test_stimuli_Consent = [{components: [{ type: "HtmlComponent", coordinates: {"x":0,"y":22.7586206897}, zIndex: 1, stimulus: "<p id=\"iehj-2\" style=\"box-sizing: border-box; font-size: 40px; line-height: 50px;\"></p><p id=\"iy0m\" style=\"box-sizing: border-box; font-size: 40px; line-height: 50px;\"><strong id=\"ice1\" style=\"box-sizing: border-box;\">Consentimiento informado</strong></p><p id=\"ivxi\" style=\"box-sizing: border-box; font-size: 35px; line-height: 50px;\">Se le invita a participar en un estudio sobre atención y control cognitivo. <br id=\"i4uq\" style=\"box-sizing: border-box;\">La actividad consiste en responder a estímulos visuales mediante el teclado <br id=\"i3zr1\" style=\"box-sizing: border-box;\">y dura aproximadamente 10 minutos.</p><p id=\"ibjk\" style=\"box-sizing: border-box; font-size: 35px; line-height: 50px;\">Se registrarán sus respuestas y tiempos de reacción con fines de investigación. <br id=\"i8ish\" style=\"box-sizing: border-box;\">Los datos serán tratados de manera confidencial. La actividad implica riesgos <br id=\"ily19\" style=\"box-sizing: border-box;\">mínimos y puede ocasionar cansancio leve. <br id=\"i57tg\" style=\"box-sizing: border-box;\">No se ofrecen beneficios directos.</p><p id=\"i6mjz\" style=\"box-sizing: border-box; font-size: 35px; line-height: 50px;\">Su participación es voluntaria y puede retirarse en cualquier momento sin <br id=\"ilyhc\" style=\"box-sizing: border-box;\">consecuencia alguna.</p><p id=\"iyprb\" style=\"box-sizing: border-box; font-size: 35px; line-height: 50px;\">Al aceptar, declara tener al menos 18 años, haber comprendido esta <br id=\"i4yac\" style=\"box-sizing: border-box;\">información y autorizar el uso de sus datos para los fines descritos.</p><p id=\"ipb1i\" style=\"box-sizing: border-box; font-size: 35px; line-height: 50px;\">¿Acepta participar voluntariamente?</p><p id=\"ihjsj\" style=\"box-sizing: border-box;\"></p>", name: "HtmlComponent_1" }],
response_components: [{ type: "ButtonResponseComponent", coordinates: {"x":-30,"y":-50}, zIndex: 2, choices: ["Sí acepto participar"], button_color: "#22c55e", button_text_color: "#ffffff", button_border_radius: 5, button_border_color: "#22c55e", button_border_width: 1, button_padding: "6px 14px", name: "ButtonResponseComponent_1", _button_font_size_runtime_vw: 1.5625, component_id: "ButtonResponseComponent-1796698855599" }, { type: "ButtonResponseComponent", coordinates: {"x":20,"y":-50}, zIndex: 3, choices: ["No acepto participar"], button_color: "#ef4444", button_text_color: "#ffffff", button_border_radius: 5, button_border_color: "#ef4444", button_border_width: 1, button_padding: "6px 14px", name: "ButtonResponseComponent_1_copy", _button_font_size_runtime_vw: 1.5625, component_id: "ButtonResponseComponent-1796698948222-0-cnmte0" }]}];
    const Consent_timeline = {
    type: DynamicPlugin, components: jsPsych.timelineVariable("components"),
response_components: jsPsych.timelineVariable("response_components"),

data: {
    rt: "rt",
    trial_id: 1796698610862,
    builder_id: 1796698610862,
    trial_name: "Consent",
    
    branches: [1796698974633,1796698981799],
    branchConditions: [{"id":1796756737977,"rules":[{"column":"","op":"==","value":"Sí acepto participar","fieldType":"response_components","componentIdx":"ButtonResponseComponent_1","prop":"response"}],"nextTrialId":"1796698974633","customParameters":{}},{"id":1796756758029,"rules":[{"column":"","op":"==","value":"No acepto participar","fieldType":"response_components","componentIdx":"ButtonResponseComponent_1_copy","prop":"response"}],"nextTrialId":"1796698981799","customParameters":{}}],
    defaultNextTrialId: 1796698981799,
  },
    
    on_start: function(trial) {
      // Then apply custom parameters from branching conditions (higher priority)
      const branchParameters = window.ExpBuilderNavigation?.takeParameters(trial.data?.builder_id ?? trial.data?.trial_id);

      if (branchParameters && typeof branchParameters === 'object') {
        Object.entries(branchParameters).forEach(([key, param]) => {
          if (param && param.source !== 'none') {
            // Parse key to check if it's a nested survey question
            const parts = key.split('::');
            
            if (parts.length === 4) {
              // Format: fieldType::componentName::survey_json::questionName
              const [fieldType, componentName, propName, questionName] = parts;
              
              if (fieldType && componentName && propName === 'survey_json' && questionName) {
                // Find the component by name in the field array
                const fieldArray = trial[fieldType];
                if (Array.isArray(fieldArray)) {
                  const compIndex = fieldArray.findIndex(c => c.name === componentName);
                  if (compIndex !== -1 && fieldArray[compIndex].survey_json) {
                    // Survey questions can live in a root "elements" array or
                    // inside "pages"; survey-core ignores page questions when
                    // both exist.
                    const findSurveyQuestion = (surveyJson, questionName) => {
                      if (!surveyJson) return undefined;
                      const lists = [];
                      if (Array.isArray(surveyJson.pages)) {
                        for (const page of surveyJson.pages) {
                          if (Array.isArray(page && page.elements)) lists.push(page.elements);
                        }
                      }
                      if (Array.isArray(surveyJson.elements)) lists.push(surveyJson.elements);
                      for (const list of lists) {
                        const found = list.find((item) => item && item.name === questionName);
                        if (found) return found;
                      }
                      return undefined;
                    };
                    const question = findSurveyQuestion(fieldArray[compIndex].survey_json, questionName);
                    
                    if (question) {
                      // Apply the override value (from typed or csv)
                      let valueToSet;
                      if (param.source === 'typed') {
                        valueToSet = String(param.value); // Convert to string for SurveyJS
                      } else if (param.source === 'csv') {
                        valueToSet = String(trial[param.value]); // Get from CSV column and convert to string
                      }
                      
                      if (valueToSet !== undefined && valueToSet !== null) {
                        question.defaultValue = valueToSet;
                      }
                    }
                  }
                }
              }
            } else if (parts.length === 3) {
              // Format: fieldType::componentName::property (for DynamicPlugin components)
              const [fieldType, componentName, propName] = parts;
              
              if (fieldType && componentName && propName) {
                // Find the component by name in the field array
                const fieldArray = trial[fieldType];
                if (Array.isArray(fieldArray)) {
                  const compIndex = fieldArray.findIndex(c => c.name === componentName);
                  if (compIndex !== -1) {
                    // Apply the override value (from typed or csv)
                    let valueToSet;
                    if (param.source === 'typed') {
                      valueToSet = param.value;
                    } else if (param.source === 'csv') {
                      valueToSet = trial[param.value];
                    }
                    
                    if (valueToSet !== undefined && valueToSet !== null) {
                      fieldArray[compIndex][propName] = valueToSet;
                    }
                  }
                }
              }
            } else {
              // Normal parameter (not nested survey question)
              if (param.source === 'typed' && param.value !== undefined && param.value !== null) {
                trial[key] = param.value;
              } else if (param.source === 'csv' && param.value !== undefined && param.value !== null) {
                trial[key] = trial[param.value];
              }
            }
          }
        });
      }
      
    },
    
    on_finish: function(data) {
    
    
      const branchDecision = window.ExpBuilderBranching.decide(
        data, [1796698974633,1796698981799], [{"id":1796756737977,"rules":[{"column":"","op":"==","value":"Sí acepto participar","fieldType":"response_components","componentIdx":"ButtonResponseComponent_1","prop":"response"}],"nextTrialId":"1796698974633","customParameters":{}},{"id":1796756758029,"rules":[{"column":"","op":"==","value":"No acepto participar","fieldType":"response_components","componentIdx":"ButtonResponseComponent_1_copy","prop":"response"}],"nextTrialId":"1796698981799","customParameters":{}}], 1796698981799
      );
      window.ExpBuilderNavigation?.requestBranch(data, branchDecision);
  
  },};
    const Consent_procedure = {
    timeline: 
    [Consent_timeline],
    timeline_variables: test_stimuli_Consent,
    };
    timeline.push(Consent_procedure);
  
window.ExpBuilderNavigation?.registerTrial(1796698610862, Consent_procedure);


const test_stimuli_Demographics = [{components: [],
response_components: [{ type: "SurveyComponent", coordinates: {"x":0,"y":0}, zIndex: 1, survey_json: {"pages":[{"elements":[{"type":"text","name":"question1","title":"Fecha de nacimiento","isRequired":true,"inputType":"date"},{"type":"radiogroup","name":"question2","title":"Sexo asignado al nacer","isRequired":true,"choices":[{"value":"Hombre","text":"Hombre","imageLink":""},{"value":"Mujer","text":"Mujer","imageLink":""},{"value":"Prefiero no responder","text":"Prefiero no responder","imageLink":""}]},{"type":"radiogroup","name":"question3","title":"Género","isRequired":true,"choices":[{"value":"Hombre","text":"Hombre","imageLink":""},{"value":"Mujer ","text":"Mujer ","imageLink":""},{"value":"No binario","text":"No binario","imageLink":""},{"value":"Prefiero no responder","text":"Prefiero no responder","imageLink":""}]},{"type":"radiogroup","name":"question4","title":"¿Cuál es su mano dominante?","isRequired":true,"choices":[{"value":"Derecha","text":"Derecha","imageLink":""},{"value":"Izquierda","text":"Izquierda","imageLink":""},{"value":"Ambas","text":"Ambas","imageLink":""}]},{"type":"radiogroup","name":"question5","title":"¿Tiene visión normal o corregida mediante lentes?","isRequired":true,"choices":[{"value":"Sí","text":"Sí","imageLink":""},{"value":"No","text":"No","imageLink":""}]}]}],"contentScale":120,"themeVariables":{"--sjs-primary-backcolor":"#000000","--sjs-general-forecolor":"#000000","--sjs-general-backcolor-dim":"#ffffff"}}, name: "SurveyComponent_1", survey_height: 1310, survey_width: 1269, component_id: "SurveyComponent-1796699282819" }]}];
    const Demographics_timeline = {
    type: DynamicPlugin, components: jsPsych.timelineVariable("components"),
response_components: jsPsych.timelineVariable("response_components"),

data: {
    rt: "rt",
    trial_id: 1796698974633,
    builder_id: 1796698974633,
    trial_name: "Demographics",
    
    branches: [1796757345547],
    branchConditions: [],
    defaultNextTrialId: 1796757345547,
  },
    
    on_start: function(trial) {
      // Then apply custom parameters from branching conditions (higher priority)
      const branchParameters = window.ExpBuilderNavigation?.takeParameters(trial.data?.builder_id ?? trial.data?.trial_id);

      if (branchParameters && typeof branchParameters === 'object') {
        Object.entries(branchParameters).forEach(([key, param]) => {
          if (param && param.source !== 'none') {
            // Parse key to check if it's a nested survey question
            const parts = key.split('::');
            
            if (parts.length === 4) {
              // Format: fieldType::componentName::survey_json::questionName
              const [fieldType, componentName, propName, questionName] = parts;
              
              if (fieldType && componentName && propName === 'survey_json' && questionName) {
                // Find the component by name in the field array
                const fieldArray = trial[fieldType];
                if (Array.isArray(fieldArray)) {
                  const compIndex = fieldArray.findIndex(c => c.name === componentName);
                  if (compIndex !== -1 && fieldArray[compIndex].survey_json) {
                    // Survey questions can live in a root "elements" array or
                    // inside "pages"; survey-core ignores page questions when
                    // both exist.
                    const findSurveyQuestion = (surveyJson, questionName) => {
                      if (!surveyJson) return undefined;
                      const lists = [];
                      if (Array.isArray(surveyJson.pages)) {
                        for (const page of surveyJson.pages) {
                          if (Array.isArray(page && page.elements)) lists.push(page.elements);
                        }
                      }
                      if (Array.isArray(surveyJson.elements)) lists.push(surveyJson.elements);
                      for (const list of lists) {
                        const found = list.find((item) => item && item.name === questionName);
                        if (found) return found;
                      }
                      return undefined;
                    };
                    const question = findSurveyQuestion(fieldArray[compIndex].survey_json, questionName);
                    
                    if (question) {
                      // Apply the override value (from typed or csv)
                      let valueToSet;
                      if (param.source === 'typed') {
                        valueToSet = String(param.value); // Convert to string for SurveyJS
                      } else if (param.source === 'csv') {
                        valueToSet = String(trial[param.value]); // Get from CSV column and convert to string
                      }
                      
                      if (valueToSet !== undefined && valueToSet !== null) {
                        question.defaultValue = valueToSet;
                      }
                    }
                  }
                }
              }
            } else if (parts.length === 3) {
              // Format: fieldType::componentName::property (for DynamicPlugin components)
              const [fieldType, componentName, propName] = parts;
              
              if (fieldType && componentName && propName) {
                // Find the component by name in the field array
                const fieldArray = trial[fieldType];
                if (Array.isArray(fieldArray)) {
                  const compIndex = fieldArray.findIndex(c => c.name === componentName);
                  if (compIndex !== -1) {
                    // Apply the override value (from typed or csv)
                    let valueToSet;
                    if (param.source === 'typed') {
                      valueToSet = param.value;
                    } else if (param.source === 'csv') {
                      valueToSet = trial[param.value];
                    }
                    
                    if (valueToSet !== undefined && valueToSet !== null) {
                      fieldArray[compIndex][propName] = valueToSet;
                    }
                  }
                }
              }
            } else {
              // Normal parameter (not nested survey question)
              if (param.source === 'typed' && param.value !== undefined && param.value !== null) {
                trial[key] = param.value;
              } else if (param.source === 'csv' && param.value !== undefined && param.value !== null) {
                trial[key] = trial[param.value];
              }
            }
          }
        });
      }
      
    },
    
    on_finish: function(data) {
    
    
      const branchDecision = window.ExpBuilderBranching.decide(
        data, [1796757345547], [], 1796757345547
      );
      window.ExpBuilderNavigation?.requestBranch(data, branchDecision);
  
  },};
    const Demographics_procedure = {
    timeline: 
    [Demographics_timeline],
    timeline_variables: test_stimuli_Demographics,
    };
    timeline.push(Demographics_procedure);
  
window.ExpBuilderNavigation?.registerTrial(1796698974633, Demographics_procedure);


const test_stimuli_no_consent = [{components: [{ type: "HtmlComponent", coordinates: {"x":-0.078125,"y":0}, zIndex: 1, stimulus: "<p id=\"i5wd\" style=\"box-sizing: border-box; color: #ca0000; text-align: center;\"><span id=\"id2d\" style=\"box-sizing: border-box; text-align: center;\"><b id=\"im3g\" style=\"box-sizing: border-box; text-align: center; font-size: 45px; line-height: 50px;\">El experimento finalizó porque no aceptó los términos de <br id=\"i4r8\" style=\"box-sizing: border-box;\">participación. <br id=\"iqhk\" style=\"box-sizing: border-box;\"><br id=\"ildk\" style=\"box-sizing: border-box;\">Puede cerrar el navegador.</b></span></p>", name: "HtmlComponent_1" }],
response_components: [{ type: "ButtonResponseComponent", coordinates: {"x":-0.078125,"y":-50}, zIndex: 2, choices: ["Salir"], button_color: "#ef4444", button_text_color: "#ffffff", button_border_radius: 10, button_border_color: "#ef4444", button_border_width: 1, button_padding: "6px 14px", name: "ButtonResponseComponent_1", _button_font_size_runtime_vw: 1.5625, component_id: "ButtonResponseComponent-1796756670879" }]}];
    const no_consent_timeline = {
    type: DynamicPlugin, components: jsPsych.timelineVariable("components"),
response_components: jsPsych.timelineVariable("response_components"),

data: {
    rt: "rt",
    trial_id: 1796698981799,
    builder_id: 1796698981799,
    trial_name: "no_consent",
    
    branches: [],
    branchConditions: [],
    defaultNextTrialId: null,
  },
    
    on_start: function(trial) {
      // Then apply custom parameters from branching conditions (higher priority)
      const branchParameters = window.ExpBuilderNavigation?.takeParameters(trial.data?.builder_id ?? trial.data?.trial_id);

      if (branchParameters && typeof branchParameters === 'object') {
        Object.entries(branchParameters).forEach(([key, param]) => {
          if (param && param.source !== 'none') {
            // Parse key to check if it's a nested survey question
            const parts = key.split('::');
            
            if (parts.length === 4) {
              // Format: fieldType::componentName::survey_json::questionName
              const [fieldType, componentName, propName, questionName] = parts;
              
              if (fieldType && componentName && propName === 'survey_json' && questionName) {
                // Find the component by name in the field array
                const fieldArray = trial[fieldType];
                if (Array.isArray(fieldArray)) {
                  const compIndex = fieldArray.findIndex(c => c.name === componentName);
                  if (compIndex !== -1 && fieldArray[compIndex].survey_json) {
                    // Survey questions can live in a root "elements" array or
                    // inside "pages"; survey-core ignores page questions when
                    // both exist.
                    const findSurveyQuestion = (surveyJson, questionName) => {
                      if (!surveyJson) return undefined;
                      const lists = [];
                      if (Array.isArray(surveyJson.pages)) {
                        for (const page of surveyJson.pages) {
                          if (Array.isArray(page && page.elements)) lists.push(page.elements);
                        }
                      }
                      if (Array.isArray(surveyJson.elements)) lists.push(surveyJson.elements);
                      for (const list of lists) {
                        const found = list.find((item) => item && item.name === questionName);
                        if (found) return found;
                      }
                      return undefined;
                    };
                    const question = findSurveyQuestion(fieldArray[compIndex].survey_json, questionName);
                    
                    if (question) {
                      // Apply the override value (from typed or csv)
                      let valueToSet;
                      if (param.source === 'typed') {
                        valueToSet = String(param.value); // Convert to string for SurveyJS
                      } else if (param.source === 'csv') {
                        valueToSet = String(trial[param.value]); // Get from CSV column and convert to string
                      }
                      
                      if (valueToSet !== undefined && valueToSet !== null) {
                        question.defaultValue = valueToSet;
                      }
                    }
                  }
                }
              }
            } else if (parts.length === 3) {
              // Format: fieldType::componentName::property (for DynamicPlugin components)
              const [fieldType, componentName, propName] = parts;
              
              if (fieldType && componentName && propName) {
                // Find the component by name in the field array
                const fieldArray = trial[fieldType];
                if (Array.isArray(fieldArray)) {
                  const compIndex = fieldArray.findIndex(c => c.name === componentName);
                  if (compIndex !== -1) {
                    // Apply the override value (from typed or csv)
                    let valueToSet;
                    if (param.source === 'typed') {
                      valueToSet = param.value;
                    } else if (param.source === 'csv') {
                      valueToSet = trial[param.value];
                    }
                    
                    if (valueToSet !== undefined && valueToSet !== null) {
                      fieldArray[compIndex][propName] = valueToSet;
                    }
                  }
                }
              }
            } else {
              // Normal parameter (not nested survey question)
              if (param.source === 'typed' && param.value !== undefined && param.value !== null) {
                trial[key] = param.value;
              } else if (param.source === 'csv' && param.value !== undefined && param.value !== null) {
                trial[key] = trial[param.value];
              }
            }
          }
        });
      }
      
    },
    
    on_finish: function(data) {
    
    
      const branchDecision = window.ExpBuilderBranching.decide(
        data, [], [], null
      );
      window.ExpBuilderNavigation?.requestBranch(data, branchDecision);
  
  },};
    const no_consent_procedure = {
    timeline: 
    [no_consent_timeline],
    timeline_variables: test_stimuli_no_consent,
    };
    timeline.push(no_consent_procedure);
  
window.ExpBuilderNavigation?.registerTrial(1796698981799, no_consent_procedure);


const test_stimuli_instructions = [{components: [{ type: "HtmlComponent", coordinates: {"x":-2.4609375,"y":16.9655172414}, zIndex: 1, stimulus: "<p id=\"iock\" style=\"box-sizing: border-box; font-size: 40px; line-height: 50px;\"></p><h1 id=\"ik3o\" style=\"box-sizing: border-box; font-size: 45px;\">Instrucciones</h1><p id=\"ibgv\" style=\"box-sizing: border-box; font-size: 40px; line-height: 50px;\">En esta tarea aparecerán cinco flechas en el centro de la pantalla.</p><p id=\"i844\" style=\"box-sizing: border-box; font-size: 40px; line-height: 50px;\">Identifica la dirección de la <strong id=\"iup7h\" style=\"box-sizing: border-box;\">flecha central</strong>, ignorando las demás.</p><ul id=\"inr6f\" style=\"box-sizing: border-box;\"><li id=\"ibfjb\" style=\"box-sizing: border-box;\"><p id=\"i31rn\" style=\"box-sizing: border-box; font-size: 40px; line-height: 50px;\">Presione la tecla <strong id=\"i3xtb\" style=\"box-sizing: border-box;\">X</strong> si la flecha central apunta hacia la izquierda.</p></li><li id=\"i0qav\" style=\"box-sizing: border-box;\"><p id=\"i6iv4\" style=\"box-sizing: border-box; font-size: 40px; line-height: 50px;\">Presione la tecla <strong id=\"i3muj\" style=\"box-sizing: border-box;\">M</strong> si la flecha central apunta hacia la derecha.</p></li></ul><p id=\"i2eqq\" style=\"box-sizing: border-box; font-size: 40px; line-height: 50px;\">Por ejemplo:</p><p id=\"imr5f\" style=\"box-sizing: border-box; font-size: 50px; line-height: 50px;\"><strong id=\"ibumw\" style=\"box-sizing: border-box;\">← ← → ← ←</strong> — Presione M.</p><p id=\"iwwfe\" style=\"box-sizing: border-box; font-size: 50px; line-height: 50px;\"><strong id=\"isgah\" style=\"box-sizing: border-box;\">→ → ← → →</strong> — Presione X.</p><p id=\"iq1qh\" style=\"box-sizing: border-box; font-size: 40px; line-height: 50px;\">Coloque el dedo índice de la mano izquierda sobre la tecla X <br id=\"it28g\" style=\"box-sizing: border-box;\">y el de la mano derecha sobre la tecla M.</p><p id=\"idphi\" style=\"box-sizing: border-box; font-size: 40px; line-height: 50px;\">Antes de cada grupo de flechas aparecerá una cruz. Mantenga <br id=\"ijrcs\" style=\"box-sizing: border-box;\">su mirada en ella hasta que aparezcan las flechas.</p><p id=\"iqmqg\" style=\"box-sizing: border-box; font-size: 40px; line-height: 50px;\">Responda <strong id=\"i5rqh\" style=\"box-sizing: border-box;\">lo más rápido y correctamente posible</strong>.</p><p id=\"i10nf\" style=\"box-sizing: border-box;\"></p>", name: "HtmlComponent_1" }],
response_components: [{ type: "ButtonResponseComponent", coordinates: {"x":0,"y":-70}, zIndex: 2, choices: ["Comenzar"], button_color: "#ffffff", button_text_color: "#000000", button_border_radius: 10, button_border_color: "#000000", button_border_width: 2, button_padding: "6px 14px", name: "ButtonResponseComponent_1", _button_font_size_runtime_vw: 1.5625, component_id: "ButtonResponseComponent-1796757752867" }]}];
    const instructions_timeline = {
    type: DynamicPlugin, components: jsPsych.timelineVariable("components"),
response_components: jsPsych.timelineVariable("response_components"),

data: {
    rt: "rt",
    trial_id: 1796757345547,
    builder_id: 1796757345547,
    trial_name: "instructions",
    
    branches: [1796757839376],
    branchConditions: [],
    defaultNextTrialId: 1796757839376,
  },
    
    on_start: function(trial) {
      // Then apply custom parameters from branching conditions (higher priority)
      const branchParameters = window.ExpBuilderNavigation?.takeParameters(trial.data?.builder_id ?? trial.data?.trial_id);

      if (branchParameters && typeof branchParameters === 'object') {
        Object.entries(branchParameters).forEach(([key, param]) => {
          if (param && param.source !== 'none') {
            // Parse key to check if it's a nested survey question
            const parts = key.split('::');
            
            if (parts.length === 4) {
              // Format: fieldType::componentName::survey_json::questionName
              const [fieldType, componentName, propName, questionName] = parts;
              
              if (fieldType && componentName && propName === 'survey_json' && questionName) {
                // Find the component by name in the field array
                const fieldArray = trial[fieldType];
                if (Array.isArray(fieldArray)) {
                  const compIndex = fieldArray.findIndex(c => c.name === componentName);
                  if (compIndex !== -1 && fieldArray[compIndex].survey_json) {
                    // Survey questions can live in a root "elements" array or
                    // inside "pages"; survey-core ignores page questions when
                    // both exist.
                    const findSurveyQuestion = (surveyJson, questionName) => {
                      if (!surveyJson) return undefined;
                      const lists = [];
                      if (Array.isArray(surveyJson.pages)) {
                        for (const page of surveyJson.pages) {
                          if (Array.isArray(page && page.elements)) lists.push(page.elements);
                        }
                      }
                      if (Array.isArray(surveyJson.elements)) lists.push(surveyJson.elements);
                      for (const list of lists) {
                        const found = list.find((item) => item && item.name === questionName);
                        if (found) return found;
                      }
                      return undefined;
                    };
                    const question = findSurveyQuestion(fieldArray[compIndex].survey_json, questionName);
                    
                    if (question) {
                      // Apply the override value (from typed or csv)
                      let valueToSet;
                      if (param.source === 'typed') {
                        valueToSet = String(param.value); // Convert to string for SurveyJS
                      } else if (param.source === 'csv') {
                        valueToSet = String(trial[param.value]); // Get from CSV column and convert to string
                      }
                      
                      if (valueToSet !== undefined && valueToSet !== null) {
                        question.defaultValue = valueToSet;
                      }
                    }
                  }
                }
              }
            } else if (parts.length === 3) {
              // Format: fieldType::componentName::property (for DynamicPlugin components)
              const [fieldType, componentName, propName] = parts;
              
              if (fieldType && componentName && propName) {
                // Find the component by name in the field array
                const fieldArray = trial[fieldType];
                if (Array.isArray(fieldArray)) {
                  const compIndex = fieldArray.findIndex(c => c.name === componentName);
                  if (compIndex !== -1) {
                    // Apply the override value (from typed or csv)
                    let valueToSet;
                    if (param.source === 'typed') {
                      valueToSet = param.value;
                    } else if (param.source === 'csv') {
                      valueToSet = trial[param.value];
                    }
                    
                    if (valueToSet !== undefined && valueToSet !== null) {
                      fieldArray[compIndex][propName] = valueToSet;
                    }
                  }
                }
              }
            } else {
              // Normal parameter (not nested survey question)
              if (param.source === 'typed' && param.value !== undefined && param.value !== null) {
                trial[key] = param.value;
              } else if (param.source === 'csv' && param.value !== undefined && param.value !== null) {
                trial[key] = trial[param.value];
              }
            }
          }
        });
      }
      
    },
    
    on_finish: function(data) {
    
    
      const branchDecision = window.ExpBuilderBranching.decide(
        data, [1796757839376], [], 1796757839376
      );
      window.ExpBuilderNavigation?.requestBranch(data, branchDecision);
  
  },};
    const instructions_procedure = {
    timeline: 
    [instructions_timeline],
    timeline_variables: test_stimuli_instructions,
    };
    timeline.push(instructions_procedure);
  
window.ExpBuilderNavigation?.registerTrial(1796757345547, instructions_procedure);



    const test_stimuli_loop_1796757848564 = [
  {
    "components_fix_practice": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_practice": [],
    "trial_duration_fix_practice": 1700,
    "response_ends_trial_fix_practice": false,
    "components_arrows_practice": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 10
        },
        "zIndex": 3,
        "stimulus": "img/flanker_incongruent_right.png",
        "name": "ImageComponent_1"
      },
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 87.8125,
          "y": 92.7586206897
        },
        "zIndex": 4,
        "text": "incongruent",
        "font_color": "#ffffff",
        "font_family": "sans-serif",
        "font_weight": "normal",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "m",
        "_font_size_runtime_vw": 0.625
      }
    ],
    "response_components_arrows_practice": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -40
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "correct_response": "m",
        "component_id": "KeyboardResponseComponent-1796759976014"
      }
    ],
    "components_correct": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "Correcto",
        "font_color": "#22c55e",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_correct": [],
    "trial_duration_correct": 500,
    "response_ends_trial_correct": false,
    "components_iti_correct": [],
    "response_components_iti_correct": [],
    "trial_duration_iti_correct": 600,
    "flanker_source_trial": 1,
    "flanker_congruency": "incongruent",
    "flanker_correct_key": "m",
    "flanker_iti_ms": 600
  },
  {
    "components_fix_practice": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_practice": [],
    "trial_duration_fix_practice": 1700,
    "response_ends_trial_fix_practice": false,
    "components_arrows_practice": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 10
        },
        "zIndex": 3,
        "stimulus": "img/flanker_congruent_right.png",
        "name": "ImageComponent_1"
      },
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 87.8125,
          "y": 92.7586206897
        },
        "zIndex": 4,
        "text": "congruent",
        "font_color": "#ffffff",
        "font_family": "sans-serif",
        "font_weight": "normal",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "m",
        "_font_size_runtime_vw": 0.625
      }
    ],
    "response_components_arrows_practice": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -40
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "correct_response": "m",
        "component_id": "KeyboardResponseComponent-1796759976014"
      }
    ],
    "components_correct": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "Correcto",
        "font_color": "#22c55e",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_correct": [],
    "trial_duration_correct": 500,
    "response_ends_trial_correct": false,
    "components_iti_correct": [],
    "response_components_iti_correct": [],
    "trial_duration_iti_correct": 1000,
    "flanker_source_trial": 2,
    "flanker_congruency": "congruent",
    "flanker_correct_key": "m",
    "flanker_iti_ms": 1000
  },
  {
    "components_fix_practice": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_practice": [],
    "trial_duration_fix_practice": 1700,
    "response_ends_trial_fix_practice": false,
    "components_arrows_practice": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 10
        },
        "zIndex": 3,
        "stimulus": "img/flanker_incongruent_left.png",
        "name": "ImageComponent_1"
      },
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 87.8125,
          "y": 92.7586206897
        },
        "zIndex": 4,
        "text": "incongruent",
        "font_color": "#ffffff",
        "font_family": "sans-serif",
        "font_weight": "normal",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "x",
        "_font_size_runtime_vw": 0.625
      }
    ],
    "response_components_arrows_practice": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -40
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "correct_response": "x",
        "component_id": "KeyboardResponseComponent-1796759976014"
      }
    ],
    "components_correct": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "Correcto",
        "font_color": "#22c55e",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_correct": [],
    "trial_duration_correct": 500,
    "response_ends_trial_correct": false,
    "components_iti_correct": [],
    "response_components_iti_correct": [],
    "trial_duration_iti_correct": 800,
    "flanker_source_trial": 3,
    "flanker_congruency": "incongruent",
    "flanker_correct_key": "x",
    "flanker_iti_ms": 800
  },
  {
    "components_fix_practice": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_practice": [],
    "trial_duration_fix_practice": 1700,
    "response_ends_trial_fix_practice": false,
    "components_arrows_practice": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 10
        },
        "zIndex": 3,
        "stimulus": "img/flanker_congruent_left.png",
        "name": "ImageComponent_1"
      },
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 87.8125,
          "y": 92.7586206897
        },
        "zIndex": 4,
        "text": "congruent",
        "font_color": "#ffffff",
        "font_family": "sans-serif",
        "font_weight": "normal",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "x",
        "_font_size_runtime_vw": 0.625
      }
    ],
    "response_components_arrows_practice": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -40
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "correct_response": "x",
        "component_id": "KeyboardResponseComponent-1796759976014"
      }
    ],
    "components_correct": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "Correcto",
        "font_color": "#22c55e",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_correct": [],
    "trial_duration_correct": 500,
    "response_ends_trial_correct": false,
    "components_iti_correct": [],
    "response_components_iti_correct": [],
    "trial_duration_iti_correct": 600,
    "flanker_source_trial": 4,
    "flanker_congruency": "congruent",
    "flanker_correct_key": "x",
    "flanker_iti_ms": 600
  },
  {
    "components_fix_practice": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_practice": [],
    "trial_duration_fix_practice": 1700,
    "response_ends_trial_fix_practice": false,
    "components_arrows_practice": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 10
        },
        "zIndex": 3,
        "stimulus": "img/flanker_congruent_right.png",
        "name": "ImageComponent_1"
      },
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 87.8125,
          "y": 92.7586206897
        },
        "zIndex": 4,
        "text": "congruent",
        "font_color": "#ffffff",
        "font_family": "sans-serif",
        "font_weight": "normal",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "m",
        "_font_size_runtime_vw": 0.625
      }
    ],
    "response_components_arrows_practice": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -40
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "correct_response": "m",
        "component_id": "KeyboardResponseComponent-1796759976014"
      }
    ],
    "components_correct": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "Correcto",
        "font_color": "#22c55e",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_correct": [],
    "trial_duration_correct": 500,
    "response_ends_trial_correct": false,
    "components_iti_correct": [],
    "response_components_iti_correct": [],
    "trial_duration_iti_correct": 800,
    "flanker_source_trial": 5,
    "flanker_congruency": "congruent",
    "flanker_correct_key": "m",
    "flanker_iti_ms": 800
  },
  {
    "components_fix_practice": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_practice": [],
    "trial_duration_fix_practice": 1700,
    "response_ends_trial_fix_practice": false,
    "components_arrows_practice": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 10
        },
        "zIndex": 3,
        "stimulus": "img/flanker_incongruent_left.png",
        "name": "ImageComponent_1"
      },
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 87.8125,
          "y": 92.7586206897
        },
        "zIndex": 4,
        "text": "incongruent",
        "font_color": "#ffffff",
        "font_family": "sans-serif",
        "font_weight": "normal",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "x",
        "_font_size_runtime_vw": 0.625
      }
    ],
    "response_components_arrows_practice": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -40
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "correct_response": "x",
        "component_id": "KeyboardResponseComponent-1796759976014"
      }
    ],
    "components_correct": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "Correcto",
        "font_color": "#22c55e",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_correct": [],
    "trial_duration_correct": 500,
    "response_ends_trial_correct": false,
    "components_iti_correct": [],
    "response_components_iti_correct": [],
    "trial_duration_iti_correct": 800,
    "flanker_source_trial": 6,
    "flanker_congruency": "incongruent",
    "flanker_correct_key": "x",
    "flanker_iti_ms": 800
  },
  {
    "components_fix_practice": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_practice": [],
    "trial_duration_fix_practice": 1700,
    "response_ends_trial_fix_practice": false,
    "components_arrows_practice": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 10
        },
        "zIndex": 3,
        "stimulus": "img/flanker_incongruent_right.png",
        "name": "ImageComponent_1"
      },
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 87.8125,
          "y": 92.7586206897
        },
        "zIndex": 4,
        "text": "incongruent",
        "font_color": "#ffffff",
        "font_family": "sans-serif",
        "font_weight": "normal",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "m",
        "_font_size_runtime_vw": 0.625
      }
    ],
    "response_components_arrows_practice": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -40
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "correct_response": "m",
        "component_id": "KeyboardResponseComponent-1796759976014"
      }
    ],
    "components_correct": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "Correcto",
        "font_color": "#22c55e",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_correct": [],
    "trial_duration_correct": 500,
    "response_ends_trial_correct": false,
    "components_iti_correct": [],
    "response_components_iti_correct": [],
    "trial_duration_iti_correct": 400,
    "flanker_source_trial": 7,
    "flanker_congruency": "incongruent",
    "flanker_correct_key": "m",
    "flanker_iti_ms": 400
  },
  {
    "components_fix_practice": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_practice": [],
    "trial_duration_fix_practice": 1700,
    "response_ends_trial_fix_practice": false,
    "components_arrows_practice": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 10
        },
        "zIndex": 3,
        "stimulus": "img/flanker_incongruent_right.png",
        "name": "ImageComponent_1"
      },
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 87.8125,
          "y": 92.7586206897
        },
        "zIndex": 4,
        "text": "incongruent",
        "font_color": "#ffffff",
        "font_family": "sans-serif",
        "font_weight": "normal",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "m",
        "_font_size_runtime_vw": 0.625
      }
    ],
    "response_components_arrows_practice": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -40
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "correct_response": "m",
        "component_id": "KeyboardResponseComponent-1796759976014"
      }
    ],
    "components_correct": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "Correcto",
        "font_color": "#22c55e",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_correct": [],
    "trial_duration_correct": 500,
    "response_ends_trial_correct": false,
    "components_iti_correct": [],
    "response_components_iti_correct": [],
    "trial_duration_iti_correct": 400,
    "flanker_source_trial": 8,
    "flanker_congruency": "incongruent",
    "flanker_correct_key": "m",
    "flanker_iti_ms": 400
  },
  {
    "components_fix_practice": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_practice": [],
    "trial_duration_fix_practice": 1700,
    "response_ends_trial_fix_practice": false,
    "components_arrows_practice": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 10
        },
        "zIndex": 3,
        "stimulus": "img/flanker_congruent_left.png",
        "name": "ImageComponent_1"
      },
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 87.8125,
          "y": 92.7586206897
        },
        "zIndex": 4,
        "text": "congruent",
        "font_color": "#ffffff",
        "font_family": "sans-serif",
        "font_weight": "normal",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "x",
        "_font_size_runtime_vw": 0.625
      }
    ],
    "response_components_arrows_practice": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -40
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "correct_response": "x",
        "component_id": "KeyboardResponseComponent-1796759976014"
      }
    ],
    "components_correct": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "Correcto",
        "font_color": "#22c55e",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_correct": [],
    "trial_duration_correct": 500,
    "response_ends_trial_correct": false,
    "components_iti_correct": [],
    "response_components_iti_correct": [],
    "trial_duration_iti_correct": 1000,
    "flanker_source_trial": 9,
    "flanker_congruency": "congruent",
    "flanker_correct_key": "x",
    "flanker_iti_ms": 1000
  },
  {
    "components_fix_practice": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_practice": [],
    "trial_duration_fix_practice": 1700,
    "response_ends_trial_fix_practice": false,
    "components_arrows_practice": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 10
        },
        "zIndex": 3,
        "stimulus": "img/flanker_congruent_left.png",
        "name": "ImageComponent_1"
      },
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 87.8125,
          "y": 92.7586206897
        },
        "zIndex": 4,
        "text": "congruent",
        "font_color": "#ffffff",
        "font_family": "sans-serif",
        "font_weight": "normal",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "x",
        "_font_size_runtime_vw": 0.625
      }
    ],
    "response_components_arrows_practice": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -40
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "correct_response": "x",
        "component_id": "KeyboardResponseComponent-1796759976014"
      }
    ],
    "components_correct": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "Correcto",
        "font_color": "#22c55e",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_correct": [],
    "trial_duration_correct": 500,
    "response_ends_trial_correct": false,
    "components_iti_correct": [],
    "response_components_iti_correct": [],
    "trial_duration_iti_correct": 600,
    "flanker_source_trial": 10,
    "flanker_congruency": "congruent",
    "flanker_correct_key": "x",
    "flanker_iti_ms": 600
  },
  {
    "components_fix_practice": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_practice": [],
    "trial_duration_fix_practice": 1700,
    "response_ends_trial_fix_practice": false,
    "components_arrows_practice": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 10
        },
        "zIndex": 3,
        "stimulus": "img/flanker_congruent_right.png",
        "name": "ImageComponent_1"
      },
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 87.8125,
          "y": 92.7586206897
        },
        "zIndex": 4,
        "text": "congruent",
        "font_color": "#ffffff",
        "font_family": "sans-serif",
        "font_weight": "normal",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "m",
        "_font_size_runtime_vw": 0.625
      }
    ],
    "response_components_arrows_practice": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -40
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "correct_response": "m",
        "component_id": "KeyboardResponseComponent-1796759976014"
      }
    ],
    "components_correct": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "Correcto",
        "font_color": "#22c55e",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_correct": [],
    "trial_duration_correct": 500,
    "response_ends_trial_correct": false,
    "components_iti_correct": [],
    "response_components_iti_correct": [],
    "trial_duration_iti_correct": 1000,
    "flanker_source_trial": 11,
    "flanker_congruency": "congruent",
    "flanker_correct_key": "m",
    "flanker_iti_ms": 1000
  },
  {
    "components_fix_practice": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_practice": [],
    "trial_duration_fix_practice": 1700,
    "response_ends_trial_fix_practice": false,
    "components_arrows_practice": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 10
        },
        "zIndex": 3,
        "stimulus": "img/flanker_incongruent_left.png",
        "name": "ImageComponent_1"
      },
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 87.8125,
          "y": 92.7586206897
        },
        "zIndex": 4,
        "text": "incongruent",
        "font_color": "#ffffff",
        "font_family": "sans-serif",
        "font_weight": "normal",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "x",
        "_font_size_runtime_vw": 0.625
      }
    ],
    "response_components_arrows_practice": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -40
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "correct_response": "x",
        "component_id": "KeyboardResponseComponent-1796759976014"
      }
    ],
    "components_correct": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "Correcto",
        "font_color": "#22c55e",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_correct": [],
    "trial_duration_correct": 500,
    "response_ends_trial_correct": false,
    "components_iti_correct": [],
    "response_components_iti_correct": [],
    "trial_duration_iti_correct": 400,
    "flanker_source_trial": 12,
    "flanker_congruency": "incongruent",
    "flanker_correct_key": "x",
    "flanker_iti_ms": 400
  }
];
    
    
    const fix_practice_timeline = {
    type: DynamicPlugin, components: jsPsych.timelineVariable("components_fix_practice"),
response_components: jsPsych.timelineVariable("response_components_fix_practice"),
trial_duration: jsPsych.timelineVariable("trial_duration_fix_practice"),
response_ends_trial: jsPsych.timelineVariable("response_ends_trial_fix_practice"),
data: {
    rt: "rt_fix_practice",
    trial_id: 1796757839376,
    builder_id: 1796757839376,
    trial_name: "fix_practice",
    isInLoop: true,
    branches: [1796759873800],
    branchConditions: [],
    defaultNextTrialId: 1796759873800,
  },
    
    on_start: function(trial) {
      // Then apply custom parameters from branching conditions (higher priority)
      const branchParameters = window.ExpBuilderNavigation?.takeParameters(trial.data?.builder_id ?? trial.data?.trial_id);

      if (branchParameters && typeof branchParameters === 'object') {
        Object.entries(branchParameters).forEach(([key, param]) => {
          if (param && param.source !== 'none') {
            // Parse key to check if it's a nested survey question
            const parts = key.split('::');
            
            if (parts.length === 4) {
              // Format: fieldType::componentName::survey_json::questionName
              const [fieldType, componentName, propName, questionName] = parts;
              
              if (fieldType && componentName && propName === 'survey_json' && questionName) {
                // Find the component by name in the field array
                const fieldArray = trial[fieldType];
                if (Array.isArray(fieldArray)) {
                  const compIndex = fieldArray.findIndex(c => c.name === componentName);
                  if (compIndex !== -1 && fieldArray[compIndex].survey_json) {
                    // Survey questions can live in a root "elements" array or
                    // inside "pages"; survey-core ignores page questions when
                    // both exist.
                    const findSurveyQuestion = (surveyJson, questionName) => {
                      if (!surveyJson) return undefined;
                      const lists = [];
                      if (Array.isArray(surveyJson.pages)) {
                        for (const page of surveyJson.pages) {
                          if (Array.isArray(page && page.elements)) lists.push(page.elements);
                        }
                      }
                      if (Array.isArray(surveyJson.elements)) lists.push(surveyJson.elements);
                      for (const list of lists) {
                        const found = list.find((item) => item && item.name === questionName);
                        if (found) return found;
                      }
                      return undefined;
                    };
                    const question = findSurveyQuestion(fieldArray[compIndex].survey_json, questionName);
                    
                    if (question) {
                      // Apply the override value (from typed or csv)
                      let valueToSet;
                      if (param.source === 'typed') {
                        valueToSet = String(param.value); // Convert to string for SurveyJS
                      } else if (param.source === 'csv') {
                        valueToSet = String(trial[param.value]); // Get from CSV column and convert to string
                      }
                      
                      if (valueToSet !== undefined && valueToSet !== null) {
                        question.defaultValue = valueToSet;
                      }
                    }
                  }
                }
              }
            } else if (parts.length === 3) {
              // Format: fieldType::componentName::property (for DynamicPlugin components)
              const [fieldType, componentName, propName] = parts;
              
              if (fieldType && componentName && propName) {
                // Find the component by name in the field array
                const fieldArray = trial[fieldType];
                if (Array.isArray(fieldArray)) {
                  const compIndex = fieldArray.findIndex(c => c.name === componentName);
                  if (compIndex !== -1) {
                    // Apply the override value (from typed or csv)
                    let valueToSet;
                    if (param.source === 'typed') {
                      valueToSet = param.value;
                    } else if (param.source === 'csv') {
                      valueToSet = trial[param.value];
                    }
                    
                    if (valueToSet !== undefined && valueToSet !== null) {
                      fieldArray[compIndex][propName] = valueToSet;
                    }
                  }
                }
              }
            } else {
              // Normal parameter (not nested survey question)
              if (param.source === 'typed' && param.value !== undefined && param.value !== null) {
                trial[key] = param.value;
              } else if (param.source === 'csv' && param.value !== undefined && param.value !== null) {
                trial[key] = trial[param.value];
              }
            }
          }
        });
      }
      
    },
    
    on_finish: function(data) {
    
    
      const branchDecision = window.ExpBuilderBranching.decide(
        data, [1796759873800], [], 1796759873800
      );
      window.ExpBuilderNavigation?.requestBranch(data, branchDecision);
  
  },};
window.ExpBuilderNavigation?.registerTrial(1796757839376, fix_practice_timeline);



    
    const arrows_practice_timeline = {
    type: DynamicPlugin, components: jsPsych.timelineVariable("components_arrows_practice"),
response_components: jsPsych.timelineVariable("response_components_arrows_practice"),

data: {
    rt: "rt_arrows_practice",
    trial_id: 1796759873800,
    builder_id: 1796759873800,
    trial_name: "arrows_practice",
    source_trial: jsPsych.timelineVariable("flanker_source_trial"),
    planned_iti_ms: jsPsych.timelineVariable("flanker_iti_ms"),
    isInLoop: true,
    branches: [1796760204692],
    branchConditions: [],
    defaultNextTrialId: "1796760204692",
  },
    
    on_start: function(trial) {
      // Then apply custom parameters from branching conditions (higher priority)
      const branchParameters = window.ExpBuilderNavigation?.takeParameters(trial.data?.builder_id ?? trial.data?.trial_id);

      if (branchParameters && typeof branchParameters === 'object') {
        Object.entries(branchParameters).forEach(([key, param]) => {
          if (param && param.source !== 'none') {
            // Parse key to check if it's a nested survey question
            const parts = key.split('::');
            
            if (parts.length === 4) {
              // Format: fieldType::componentName::survey_json::questionName
              const [fieldType, componentName, propName, questionName] = parts;
              
              if (fieldType && componentName && propName === 'survey_json' && questionName) {
                // Find the component by name in the field array
                const fieldArray = trial[fieldType];
                if (Array.isArray(fieldArray)) {
                  const compIndex = fieldArray.findIndex(c => c.name === componentName);
                  if (compIndex !== -1 && fieldArray[compIndex].survey_json) {
                    // Survey questions can live in a root "elements" array or
                    // inside "pages"; survey-core ignores page questions when
                    // both exist.
                    const findSurveyQuestion = (surveyJson, questionName) => {
                      if (!surveyJson) return undefined;
                      const lists = [];
                      if (Array.isArray(surveyJson.pages)) {
                        for (const page of surveyJson.pages) {
                          if (Array.isArray(page && page.elements)) lists.push(page.elements);
                        }
                      }
                      if (Array.isArray(surveyJson.elements)) lists.push(surveyJson.elements);
                      for (const list of lists) {
                        const found = list.find((item) => item && item.name === questionName);
                        if (found) return found;
                      }
                      return undefined;
                    };
                    const question = findSurveyQuestion(fieldArray[compIndex].survey_json, questionName);
                    
                    if (question) {
                      // Apply the override value (from typed or csv)
                      let valueToSet;
                      if (param.source === 'typed') {
                        valueToSet = String(param.value); // Convert to string for SurveyJS
                      } else if (param.source === 'csv') {
                        valueToSet = String(trial[param.value]); // Get from CSV column and convert to string
                      }
                      
                      if (valueToSet !== undefined && valueToSet !== null) {
                        question.defaultValue = valueToSet;
                      }
                    }
                  }
                }
              }
            } else if (parts.length === 3) {
              // Format: fieldType::componentName::property (for DynamicPlugin components)
              const [fieldType, componentName, propName] = parts;
              
              if (fieldType && componentName && propName) {
                // Find the component by name in the field array
                const fieldArray = trial[fieldType];
                if (Array.isArray(fieldArray)) {
                  const compIndex = fieldArray.findIndex(c => c.name === componentName);
                  if (compIndex !== -1) {
                    // Apply the override value (from typed or csv)
                    let valueToSet;
                    if (param.source === 'typed') {
                      valueToSet = param.value;
                    } else if (param.source === 'csv') {
                      valueToSet = trial[param.value];
                    }
                    
                    if (valueToSet !== undefined && valueToSet !== null) {
                      fieldArray[compIndex][propName] = valueToSet;
                    }
                  }
                }
              }
            } else {
              // Normal parameter (not nested survey question)
              if (param.source === 'typed' && param.value !== undefined && param.value !== null) {
                trial[key] = param.value;
              } else if (param.source === 'csv' && param.value !== undefined && param.value !== null) {
                trial[key] = trial[param.value];
              }
            }
          }
        });
      }
      
    },
    
    on_finish: function(data) {
      flankerScore(data, 0);
    
    
      const branchDecision = window.ExpBuilderBranching.decide(
        data, [1796760204692], [], "1796760204692"
      );
      window.ExpBuilderNavigation?.requestBranch(data, branchDecision);
  
  },};
window.ExpBuilderNavigation?.registerTrial(1796759873800, arrows_practice_timeline);



    
    const correct_timeline = {
    type: DynamicPlugin, components: function() { return flankerFeedbackComponents(jsPsych.evaluateTimelineVariable("components_correct")); },
response_components: jsPsych.timelineVariable("response_components_correct"),
trial_duration: jsPsych.timelineVariable("trial_duration_correct"),
response_ends_trial: jsPsych.timelineVariable("response_ends_trial_correct"),
data: {
    rt: "rt_correct",
    trial_id: 1796760204692,
    builder_id: 1796760204692,
    trial_name: "correct",
    isInLoop: true,
    branches: [1796762518305],
    branchConditions: [],
    defaultNextTrialId: 1796762518305,
  },
    
    on_start: function(trial) {
      // Then apply custom parameters from branching conditions (higher priority)
      const branchParameters = window.ExpBuilderNavigation?.takeParameters(trial.data?.builder_id ?? trial.data?.trial_id);

      if (branchParameters && typeof branchParameters === 'object') {
        Object.entries(branchParameters).forEach(([key, param]) => {
          if (param && param.source !== 'none') {
            // Parse key to check if it's a nested survey question
            const parts = key.split('::');
            
            if (parts.length === 4) {
              // Format: fieldType::componentName::survey_json::questionName
              const [fieldType, componentName, propName, questionName] = parts;
              
              if (fieldType && componentName && propName === 'survey_json' && questionName) {
                // Find the component by name in the field array
                const fieldArray = trial[fieldType];
                if (Array.isArray(fieldArray)) {
                  const compIndex = fieldArray.findIndex(c => c.name === componentName);
                  if (compIndex !== -1 && fieldArray[compIndex].survey_json) {
                    // Survey questions can live in a root "elements" array or
                    // inside "pages"; survey-core ignores page questions when
                    // both exist.
                    const findSurveyQuestion = (surveyJson, questionName) => {
                      if (!surveyJson) return undefined;
                      const lists = [];
                      if (Array.isArray(surveyJson.pages)) {
                        for (const page of surveyJson.pages) {
                          if (Array.isArray(page && page.elements)) lists.push(page.elements);
                        }
                      }
                      if (Array.isArray(surveyJson.elements)) lists.push(surveyJson.elements);
                      for (const list of lists) {
                        const found = list.find((item) => item && item.name === questionName);
                        if (found) return found;
                      }
                      return undefined;
                    };
                    const question = findSurveyQuestion(fieldArray[compIndex].survey_json, questionName);
                    
                    if (question) {
                      // Apply the override value (from typed or csv)
                      let valueToSet;
                      if (param.source === 'typed') {
                        valueToSet = String(param.value); // Convert to string for SurveyJS
                      } else if (param.source === 'csv') {
                        valueToSet = String(trial[param.value]); // Get from CSV column and convert to string
                      }
                      
                      if (valueToSet !== undefined && valueToSet !== null) {
                        question.defaultValue = valueToSet;
                      }
                    }
                  }
                }
              }
            } else if (parts.length === 3) {
              // Format: fieldType::componentName::property (for DynamicPlugin components)
              const [fieldType, componentName, propName] = parts;
              
              if (fieldType && componentName && propName) {
                // Find the component by name in the field array
                const fieldArray = trial[fieldType];
                if (Array.isArray(fieldArray)) {
                  const compIndex = fieldArray.findIndex(c => c.name === componentName);
                  if (compIndex !== -1) {
                    // Apply the override value (from typed or csv)
                    let valueToSet;
                    if (param.source === 'typed') {
                      valueToSet = param.value;
                    } else if (param.source === 'csv') {
                      valueToSet = trial[param.value];
                    }
                    
                    if (valueToSet !== undefined && valueToSet !== null) {
                      fieldArray[compIndex][propName] = valueToSet;
                    }
                  }
                }
              }
            } else {
              // Normal parameter (not nested survey question)
              if (param.source === 'typed' && param.value !== undefined && param.value !== null) {
                trial[key] = param.value;
              } else if (param.source === 'csv' && param.value !== undefined && param.value !== null) {
                trial[key] = trial[param.value];
              }
            }
          }
        });
      }
      
    },
    
    on_finish: function(data) {
    
    
      const branchDecision = window.ExpBuilderBranching.decide(
        data, [1796762518305], [], 1796762518305
      );
      window.ExpBuilderNavigation?.requestBranch(data, branchDecision);
  
  },};
window.ExpBuilderNavigation?.registerTrial(1796760204692, correct_timeline);



    
    const iti_correct_timeline = {
    type: DynamicPlugin, components: jsPsych.timelineVariable("components_iti_correct"),
response_components: jsPsych.timelineVariable("response_components_iti_correct"),
trial_duration: jsPsych.timelineVariable("trial_duration_iti_correct"),
data: {
    rt: "rt_iti_correct",
    trial_id: 1796762518305,
    builder_id: 1796762518305,
    trial_name: "iti_correct",
    isInLoop: true,
    branches: [1796762837701],
    branchConditions: [],
    defaultNextTrialId: 1796762837701,
  },
    
    on_start: function(trial) {
      // Then apply custom parameters from branching conditions (higher priority)
      const branchParameters = window.ExpBuilderNavigation?.takeParameters(trial.data?.builder_id ?? trial.data?.trial_id);

      if (branchParameters && typeof branchParameters === 'object') {
        Object.entries(branchParameters).forEach(([key, param]) => {
          if (param && param.source !== 'none') {
            // Parse key to check if it's a nested survey question
            const parts = key.split('::');
            
            if (parts.length === 4) {
              // Format: fieldType::componentName::survey_json::questionName
              const [fieldType, componentName, propName, questionName] = parts;
              
              if (fieldType && componentName && propName === 'survey_json' && questionName) {
                // Find the component by name in the field array
                const fieldArray = trial[fieldType];
                if (Array.isArray(fieldArray)) {
                  const compIndex = fieldArray.findIndex(c => c.name === componentName);
                  if (compIndex !== -1 && fieldArray[compIndex].survey_json) {
                    // Survey questions can live in a root "elements" array or
                    // inside "pages"; survey-core ignores page questions when
                    // both exist.
                    const findSurveyQuestion = (surveyJson, questionName) => {
                      if (!surveyJson) return undefined;
                      const lists = [];
                      if (Array.isArray(surveyJson.pages)) {
                        for (const page of surveyJson.pages) {
                          if (Array.isArray(page && page.elements)) lists.push(page.elements);
                        }
                      }
                      if (Array.isArray(surveyJson.elements)) lists.push(surveyJson.elements);
                      for (const list of lists) {
                        const found = list.find((item) => item && item.name === questionName);
                        if (found) return found;
                      }
                      return undefined;
                    };
                    const question = findSurveyQuestion(fieldArray[compIndex].survey_json, questionName);
                    
                    if (question) {
                      // Apply the override value (from typed or csv)
                      let valueToSet;
                      if (param.source === 'typed') {
                        valueToSet = String(param.value); // Convert to string for SurveyJS
                      } else if (param.source === 'csv') {
                        valueToSet = String(trial[param.value]); // Get from CSV column and convert to string
                      }
                      
                      if (valueToSet !== undefined && valueToSet !== null) {
                        question.defaultValue = valueToSet;
                      }
                    }
                  }
                }
              }
            } else if (parts.length === 3) {
              // Format: fieldType::componentName::property (for DynamicPlugin components)
              const [fieldType, componentName, propName] = parts;
              
              if (fieldType && componentName && propName) {
                // Find the component by name in the field array
                const fieldArray = trial[fieldType];
                if (Array.isArray(fieldArray)) {
                  const compIndex = fieldArray.findIndex(c => c.name === componentName);
                  if (compIndex !== -1) {
                    // Apply the override value (from typed or csv)
                    let valueToSet;
                    if (param.source === 'typed') {
                      valueToSet = param.value;
                    } else if (param.source === 'csv') {
                      valueToSet = trial[param.value];
                    }
                    
                    if (valueToSet !== undefined && valueToSet !== null) {
                      fieldArray[compIndex][propName] = valueToSet;
                    }
                  }
                }
              }
            } else {
              // Normal parameter (not nested survey question)
              if (param.source === 'typed' && param.value !== undefined && param.value !== null) {
                trial[key] = param.value;
              } else if (param.source === 'csv' && param.value !== undefined && param.value !== null) {
                trial[key] = trial[param.value];
              }
            }
          }
        });
      }
      
    },
    
    on_finish: function(data) {
    
    
      const branchDecision = window.ExpBuilderBranching.decide(
        data, [1796762837701], [], 1796762837701
      );
      window.ExpBuilderNavigation?.requestBranch(data, branchDecision);
  
  },};
window.ExpBuilderNavigation?.registerTrial(1796762518305, iti_correct_timeline);

    const loop_1796757848564_procedure = {
      timeline: [fix_practice_timeline, arrows_practice_timeline, correct_timeline, iti_correct_timeline],
      timeline_variables: test_stimuli_loop_1796757848564.length ? test_stimuli_loop_1796757848564 : [{}],
      get repetitions() {
    return window.ExpBuilderNavigation?.remainingLoopRepetitions("loop_1796757848564", 1) ?? 1;
  },
  randomize_order: false,
  sample: { type: 'custom', fn: function(indices) {
    if (window.ExpBuilderNavigation) {
      return window.ExpBuilderNavigation.sampleLoop("loop_1796757848564", indices, true, false);
    }
    return jsPsych.randomization.shuffle(indices);
  } },
      

  data: {
    loop_id: "loop_1796757848564"
  },
};
window.ExpBuilderNavigation?.registerLoop("loop_1796757848564", loop_1796757848564_procedure, {"entryItemId":1796757839376,"nextItemId":null});
timeline.push(loop_1796757848564_procedure);



const test_stimuli_pre_task = [{components: [{ type: "HtmlComponent", coordinates: {"x":5.6640625,"y":0}, zIndex: 1, stimulus: "<p id=\"i7i6\" style=\"box-sizing: border-box; font-size: 40px;\"></p><p id=\"i3r1\" style=\"box-sizing: border-box; font-size: 40px;\">Has terminado este bloque.</p><p id=\"iyoy\" style=\"box-sizing: border-box; font-size: 40px;\">Puedes descansar el tiempo que necesites.</p><p id=\"itwi\" style=\"box-sizing: border-box; font-size: 40px;\">Cuando estés listo, presiona «Continuar» para comenzar.</p><p id=\"i1ru9\" style=\"box-sizing: border-box;\"></p>", name: "HtmlComponent_1" }],
response_components: [{ type: "ButtonResponseComponent", coordinates: {"x":0,"y":-50}, zIndex: 2, choices: ["Continuar"], button_color: "#ffffff", button_text_color: "#000000", button_border_radius: 10, button_border_color: "#000000", button_border_width: 1, button_padding: "6px 14px", name: "ButtonResponseComponent_1", _button_font_size_runtime_vw: 1.484375, component_id: "ButtonResponseComponent-1796763376656" }]}];
    const pre_task_timeline = {
    type: DynamicPlugin, components: jsPsych.timelineVariable("components"),
response_components: jsPsych.timelineVariable("response_components"),

data: {
    rt: "rt",
    trial_id: 1796762837701,
    builder_id: 1796762837701,
    trial_name: "pre_task",
    
    branches: [1796763405566],
    branchConditions: [],
    defaultNextTrialId: 1796763405566,
  },
    
    on_start: function(trial) {
      // Then apply custom parameters from branching conditions (higher priority)
      const branchParameters = window.ExpBuilderNavigation?.takeParameters(trial.data?.builder_id ?? trial.data?.trial_id);

      if (branchParameters && typeof branchParameters === 'object') {
        Object.entries(branchParameters).forEach(([key, param]) => {
          if (param && param.source !== 'none') {
            // Parse key to check if it's a nested survey question
            const parts = key.split('::');
            
            if (parts.length === 4) {
              // Format: fieldType::componentName::survey_json::questionName
              const [fieldType, componentName, propName, questionName] = parts;
              
              if (fieldType && componentName && propName === 'survey_json' && questionName) {
                // Find the component by name in the field array
                const fieldArray = trial[fieldType];
                if (Array.isArray(fieldArray)) {
                  const compIndex = fieldArray.findIndex(c => c.name === componentName);
                  if (compIndex !== -1 && fieldArray[compIndex].survey_json) {
                    // Survey questions can live in a root "elements" array or
                    // inside "pages"; survey-core ignores page questions when
                    // both exist.
                    const findSurveyQuestion = (surveyJson, questionName) => {
                      if (!surveyJson) return undefined;
                      const lists = [];
                      if (Array.isArray(surveyJson.pages)) {
                        for (const page of surveyJson.pages) {
                          if (Array.isArray(page && page.elements)) lists.push(page.elements);
                        }
                      }
                      if (Array.isArray(surveyJson.elements)) lists.push(surveyJson.elements);
                      for (const list of lists) {
                        const found = list.find((item) => item && item.name === questionName);
                        if (found) return found;
                      }
                      return undefined;
                    };
                    const question = findSurveyQuestion(fieldArray[compIndex].survey_json, questionName);
                    
                    if (question) {
                      // Apply the override value (from typed or csv)
                      let valueToSet;
                      if (param.source === 'typed') {
                        valueToSet = String(param.value); // Convert to string for SurveyJS
                      } else if (param.source === 'csv') {
                        valueToSet = String(trial[param.value]); // Get from CSV column and convert to string
                      }
                      
                      if (valueToSet !== undefined && valueToSet !== null) {
                        question.defaultValue = valueToSet;
                      }
                    }
                  }
                }
              }
            } else if (parts.length === 3) {
              // Format: fieldType::componentName::property (for DynamicPlugin components)
              const [fieldType, componentName, propName] = parts;
              
              if (fieldType && componentName && propName) {
                // Find the component by name in the field array
                const fieldArray = trial[fieldType];
                if (Array.isArray(fieldArray)) {
                  const compIndex = fieldArray.findIndex(c => c.name === componentName);
                  if (compIndex !== -1) {
                    // Apply the override value (from typed or csv)
                    let valueToSet;
                    if (param.source === 'typed') {
                      valueToSet = param.value;
                    } else if (param.source === 'csv') {
                      valueToSet = trial[param.value];
                    }
                    
                    if (valueToSet !== undefined && valueToSet !== null) {
                      fieldArray[compIndex][propName] = valueToSet;
                    }
                  }
                }
              }
            } else {
              // Normal parameter (not nested survey question)
              if (param.source === 'typed' && param.value !== undefined && param.value !== null) {
                trial[key] = param.value;
              } else if (param.source === 'csv' && param.value !== undefined && param.value !== null) {
                trial[key] = trial[param.value];
              }
            }
          }
        });
      }
      
    },
    
    on_finish: function(data) {
    
    
      const branchDecision = window.ExpBuilderBranching.decide(
        data, [1796763405566], [], 1796763405566
      );
      window.ExpBuilderNavigation?.requestBranch(data, branchDecision);
  
  },};
    const pre_task_procedure = {
    timeline: 
    [pre_task_timeline],
    timeline_variables: test_stimuli_pre_task,
    };
    timeline.push(pre_task_procedure);
  
window.ExpBuilderNavigation?.registerTrial(1796762837701, pre_task_procedure);



    const test_stimuli_loop_1796763413792 = [
  {
    "components_fix_1": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_1": [],
    "trial_duration_fix_1": 1700,
    "response_ends_trial_fix_1": false,
    "components_arrow_1": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_incongruent_left.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_1": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796764457434",
        "correct_response": "x"
      }
    ],
    "components_iti_1": [],
    "response_components_iti_1": [],
    "trial_duration_iti_1": 600,
    "flanker_source_trial": 1,
    "flanker_congruency": "incongruent",
    "flanker_correct_key": "x",
    "flanker_iti_ms": 600
  },
  {
    "components_fix_1": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_1": [],
    "trial_duration_fix_1": 1700,
    "response_ends_trial_fix_1": false,
    "components_arrow_1": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_congruent_left.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_1": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796764457434",
        "correct_response": "x"
      }
    ],
    "components_iti_1": [],
    "response_components_iti_1": [],
    "trial_duration_iti_1": 600,
    "flanker_source_trial": 2,
    "flanker_congruency": "congruent",
    "flanker_correct_key": "x",
    "flanker_iti_ms": 600
  },
  {
    "components_fix_1": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_1": [],
    "trial_duration_fix_1": 1700,
    "response_ends_trial_fix_1": false,
    "components_arrow_1": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_incongruent_right.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_1": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796764457434",
        "correct_response": "m"
      }
    ],
    "components_iti_1": [],
    "response_components_iti_1": [],
    "trial_duration_iti_1": 1000,
    "flanker_source_trial": 3,
    "flanker_congruency": "incongruent",
    "flanker_correct_key": "m",
    "flanker_iti_ms": 1000
  },
  {
    "components_fix_1": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_1": [],
    "trial_duration_fix_1": 1700,
    "response_ends_trial_fix_1": false,
    "components_arrow_1": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_incongruent_right.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_1": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796764457434",
        "correct_response": "m"
      }
    ],
    "components_iti_1": [],
    "response_components_iti_1": [],
    "trial_duration_iti_1": 400,
    "flanker_source_trial": 4,
    "flanker_congruency": "incongruent",
    "flanker_correct_key": "m",
    "flanker_iti_ms": 400
  },
  {
    "components_fix_1": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_1": [],
    "trial_duration_fix_1": 1700,
    "response_ends_trial_fix_1": false,
    "components_arrow_1": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_incongruent_left.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_1": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796764457434",
        "correct_response": "x"
      }
    ],
    "components_iti_1": [],
    "response_components_iti_1": [],
    "trial_duration_iti_1": 1000,
    "flanker_source_trial": 5,
    "flanker_congruency": "incongruent",
    "flanker_correct_key": "x",
    "flanker_iti_ms": 1000
  },
  {
    "components_fix_1": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_1": [],
    "trial_duration_fix_1": 1700,
    "response_ends_trial_fix_1": false,
    "components_arrow_1": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_congruent_right.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_1": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796764457434",
        "correct_response": "m"
      }
    ],
    "components_iti_1": [],
    "response_components_iti_1": [],
    "trial_duration_iti_1": 600,
    "flanker_source_trial": 6,
    "flanker_congruency": "congruent",
    "flanker_correct_key": "m",
    "flanker_iti_ms": 600
  },
  {
    "components_fix_1": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_1": [],
    "trial_duration_fix_1": 1700,
    "response_ends_trial_fix_1": false,
    "components_arrow_1": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_incongruent_left.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_1": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796764457434",
        "correct_response": "x"
      }
    ],
    "components_iti_1": [],
    "response_components_iti_1": [],
    "trial_duration_iti_1": 1000,
    "flanker_source_trial": 7,
    "flanker_congruency": "incongruent",
    "flanker_correct_key": "x",
    "flanker_iti_ms": 1000
  },
  {
    "components_fix_1": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_1": [],
    "trial_duration_fix_1": 1700,
    "response_ends_trial_fix_1": false,
    "components_arrow_1": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_congruent_right.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_1": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796764457434",
        "correct_response": "m"
      }
    ],
    "components_iti_1": [],
    "response_components_iti_1": [],
    "trial_duration_iti_1": 800,
    "flanker_source_trial": 8,
    "flanker_congruency": "congruent",
    "flanker_correct_key": "m",
    "flanker_iti_ms": 800
  },
  {
    "components_fix_1": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_1": [],
    "trial_duration_fix_1": 1700,
    "response_ends_trial_fix_1": false,
    "components_arrow_1": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_incongruent_left.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_1": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796764457434",
        "correct_response": "x"
      }
    ],
    "components_iti_1": [],
    "response_components_iti_1": [],
    "trial_duration_iti_1": 400,
    "flanker_source_trial": 9,
    "flanker_congruency": "incongruent",
    "flanker_correct_key": "x",
    "flanker_iti_ms": 400
  },
  {
    "components_fix_1": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_1": [],
    "trial_duration_fix_1": 1700,
    "response_ends_trial_fix_1": false,
    "components_arrow_1": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_incongruent_left.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_1": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796764457434",
        "correct_response": "x"
      }
    ],
    "components_iti_1": [],
    "response_components_iti_1": [],
    "trial_duration_iti_1": 800,
    "flanker_source_trial": 10,
    "flanker_congruency": "incongruent",
    "flanker_correct_key": "x",
    "flanker_iti_ms": 800
  },
  {
    "components_fix_1": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_1": [],
    "trial_duration_fix_1": 1700,
    "response_ends_trial_fix_1": false,
    "components_arrow_1": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_congruent_left.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_1": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796764457434",
        "correct_response": "x"
      }
    ],
    "components_iti_1": [],
    "response_components_iti_1": [],
    "trial_duration_iti_1": 600,
    "flanker_source_trial": 11,
    "flanker_congruency": "congruent",
    "flanker_correct_key": "x",
    "flanker_iti_ms": 600
  },
  {
    "components_fix_1": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_1": [],
    "trial_duration_fix_1": 1700,
    "response_ends_trial_fix_1": false,
    "components_arrow_1": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_incongruent_left.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_1": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796764457434",
        "correct_response": "x"
      }
    ],
    "components_iti_1": [],
    "response_components_iti_1": [],
    "trial_duration_iti_1": 800,
    "flanker_source_trial": 12,
    "flanker_congruency": "incongruent",
    "flanker_correct_key": "x",
    "flanker_iti_ms": 800
  },
  {
    "components_fix_1": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_1": [],
    "trial_duration_fix_1": 1700,
    "response_ends_trial_fix_1": false,
    "components_arrow_1": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_incongruent_right.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_1": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796764457434",
        "correct_response": "m"
      }
    ],
    "components_iti_1": [],
    "response_components_iti_1": [],
    "trial_duration_iti_1": 800,
    "flanker_source_trial": 13,
    "flanker_congruency": "incongruent",
    "flanker_correct_key": "m",
    "flanker_iti_ms": 800
  },
  {
    "components_fix_1": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_1": [],
    "trial_duration_fix_1": 1700,
    "response_ends_trial_fix_1": false,
    "components_arrow_1": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_congruent_right.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_1": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796764457434",
        "correct_response": "m"
      }
    ],
    "components_iti_1": [],
    "response_components_iti_1": [],
    "trial_duration_iti_1": 600,
    "flanker_source_trial": 14,
    "flanker_congruency": "congruent",
    "flanker_correct_key": "m",
    "flanker_iti_ms": 600
  },
  {
    "components_fix_1": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_1": [],
    "trial_duration_fix_1": 1700,
    "response_ends_trial_fix_1": false,
    "components_arrow_1": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_congruent_right.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_1": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796764457434",
        "correct_response": "m"
      }
    ],
    "components_iti_1": [],
    "response_components_iti_1": [],
    "trial_duration_iti_1": 400,
    "flanker_source_trial": 15,
    "flanker_congruency": "congruent",
    "flanker_correct_key": "m",
    "flanker_iti_ms": 400
  },
  {
    "components_fix_1": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_1": [],
    "trial_duration_fix_1": 1700,
    "response_ends_trial_fix_1": false,
    "components_arrow_1": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_congruent_left.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_1": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796764457434",
        "correct_response": "x"
      }
    ],
    "components_iti_1": [],
    "response_components_iti_1": [],
    "trial_duration_iti_1": 800,
    "flanker_source_trial": 16,
    "flanker_congruency": "congruent",
    "flanker_correct_key": "x",
    "flanker_iti_ms": 800
  },
  {
    "components_fix_1": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_1": [],
    "trial_duration_fix_1": 1700,
    "response_ends_trial_fix_1": false,
    "components_arrow_1": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_incongruent_right.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_1": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796764457434",
        "correct_response": "m"
      }
    ],
    "components_iti_1": [],
    "response_components_iti_1": [],
    "trial_duration_iti_1": 1000,
    "flanker_source_trial": 17,
    "flanker_congruency": "incongruent",
    "flanker_correct_key": "m",
    "flanker_iti_ms": 1000
  },
  {
    "components_fix_1": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_1": [],
    "trial_duration_fix_1": 1700,
    "response_ends_trial_fix_1": false,
    "components_arrow_1": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_congruent_left.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_1": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796764457434",
        "correct_response": "x"
      }
    ],
    "components_iti_1": [],
    "response_components_iti_1": [],
    "trial_duration_iti_1": 400,
    "flanker_source_trial": 18,
    "flanker_congruency": "congruent",
    "flanker_correct_key": "x",
    "flanker_iti_ms": 400
  },
  {
    "components_fix_1": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_1": [],
    "trial_duration_fix_1": 1700,
    "response_ends_trial_fix_1": false,
    "components_arrow_1": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_incongruent_right.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_1": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796764457434",
        "correct_response": "m"
      }
    ],
    "components_iti_1": [],
    "response_components_iti_1": [],
    "trial_duration_iti_1": 400,
    "flanker_source_trial": 19,
    "flanker_congruency": "incongruent",
    "flanker_correct_key": "m",
    "flanker_iti_ms": 400
  },
  {
    "components_fix_1": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_1": [],
    "trial_duration_fix_1": 1700,
    "response_ends_trial_fix_1": false,
    "components_arrow_1": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_congruent_right.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_1": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796764457434",
        "correct_response": "m"
      }
    ],
    "components_iti_1": [],
    "response_components_iti_1": [],
    "trial_duration_iti_1": 800,
    "flanker_source_trial": 20,
    "flanker_congruency": "congruent",
    "flanker_correct_key": "m",
    "flanker_iti_ms": 800
  },
  {
    "components_fix_1": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_1": [],
    "trial_duration_fix_1": 1700,
    "response_ends_trial_fix_1": false,
    "components_arrow_1": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_congruent_right.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_1": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796764457434",
        "correct_response": "m"
      }
    ],
    "components_iti_1": [],
    "response_components_iti_1": [],
    "trial_duration_iti_1": 1000,
    "flanker_source_trial": 21,
    "flanker_congruency": "congruent",
    "flanker_correct_key": "m",
    "flanker_iti_ms": 1000
  },
  {
    "components_fix_1": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_1": [],
    "trial_duration_fix_1": 1700,
    "response_ends_trial_fix_1": false,
    "components_arrow_1": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_congruent_left.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_1": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796764457434",
        "correct_response": "x"
      }
    ],
    "components_iti_1": [],
    "response_components_iti_1": [],
    "trial_duration_iti_1": 400,
    "flanker_source_trial": 22,
    "flanker_congruency": "congruent",
    "flanker_correct_key": "x",
    "flanker_iti_ms": 400
  },
  {
    "components_fix_1": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_1": [],
    "trial_duration_fix_1": 1700,
    "response_ends_trial_fix_1": false,
    "components_arrow_1": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_congruent_left.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_1": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796764457434",
        "correct_response": "x"
      }
    ],
    "components_iti_1": [],
    "response_components_iti_1": [],
    "trial_duration_iti_1": 1000,
    "flanker_source_trial": 23,
    "flanker_congruency": "congruent",
    "flanker_correct_key": "x",
    "flanker_iti_ms": 1000
  },
  {
    "components_fix_1": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_1": [],
    "trial_duration_fix_1": 1700,
    "response_ends_trial_fix_1": false,
    "components_arrow_1": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_incongruent_right.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_1": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796764457434",
        "correct_response": "m"
      }
    ],
    "components_iti_1": [],
    "response_components_iti_1": [],
    "trial_duration_iti_1": 600,
    "flanker_source_trial": 24,
    "flanker_congruency": "incongruent",
    "flanker_correct_key": "m",
    "flanker_iti_ms": 600
  }
];
    
    
    const fix_1_timeline = {
    type: DynamicPlugin, components: jsPsych.timelineVariable("components_fix_1"),
response_components: jsPsych.timelineVariable("response_components_fix_1"),
trial_duration: jsPsych.timelineVariable("trial_duration_fix_1"),
response_ends_trial: jsPsych.timelineVariable("response_ends_trial_fix_1"),
data: {
    rt: "rt_fix_1",
    trial_id: 1796763405566,
    builder_id: 1796763405566,
    trial_name: "fix_1",
    isInLoop: true,
    branches: [1796764095346],
    branchConditions: [],
    defaultNextTrialId: 1796764095346,
  },
    
    on_start: function(trial) {
      // Then apply custom parameters from branching conditions (higher priority)
      const branchParameters = window.ExpBuilderNavigation?.takeParameters(trial.data?.builder_id ?? trial.data?.trial_id);

      if (branchParameters && typeof branchParameters === 'object') {
        Object.entries(branchParameters).forEach(([key, param]) => {
          if (param && param.source !== 'none') {
            // Parse key to check if it's a nested survey question
            const parts = key.split('::');
            
            if (parts.length === 4) {
              // Format: fieldType::componentName::survey_json::questionName
              const [fieldType, componentName, propName, questionName] = parts;
              
              if (fieldType && componentName && propName === 'survey_json' && questionName) {
                // Find the component by name in the field array
                const fieldArray = trial[fieldType];
                if (Array.isArray(fieldArray)) {
                  const compIndex = fieldArray.findIndex(c => c.name === componentName);
                  if (compIndex !== -1 && fieldArray[compIndex].survey_json) {
                    // Survey questions can live in a root "elements" array or
                    // inside "pages"; survey-core ignores page questions when
                    // both exist.
                    const findSurveyQuestion = (surveyJson, questionName) => {
                      if (!surveyJson) return undefined;
                      const lists = [];
                      if (Array.isArray(surveyJson.pages)) {
                        for (const page of surveyJson.pages) {
                          if (Array.isArray(page && page.elements)) lists.push(page.elements);
                        }
                      }
                      if (Array.isArray(surveyJson.elements)) lists.push(surveyJson.elements);
                      for (const list of lists) {
                        const found = list.find((item) => item && item.name === questionName);
                        if (found) return found;
                      }
                      return undefined;
                    };
                    const question = findSurveyQuestion(fieldArray[compIndex].survey_json, questionName);
                    
                    if (question) {
                      // Apply the override value (from typed or csv)
                      let valueToSet;
                      if (param.source === 'typed') {
                        valueToSet = String(param.value); // Convert to string for SurveyJS
                      } else if (param.source === 'csv') {
                        valueToSet = String(trial[param.value]); // Get from CSV column and convert to string
                      }
                      
                      if (valueToSet !== undefined && valueToSet !== null) {
                        question.defaultValue = valueToSet;
                      }
                    }
                  }
                }
              }
            } else if (parts.length === 3) {
              // Format: fieldType::componentName::property (for DynamicPlugin components)
              const [fieldType, componentName, propName] = parts;
              
              if (fieldType && componentName && propName) {
                // Find the component by name in the field array
                const fieldArray = trial[fieldType];
                if (Array.isArray(fieldArray)) {
                  const compIndex = fieldArray.findIndex(c => c.name === componentName);
                  if (compIndex !== -1) {
                    // Apply the override value (from typed or csv)
                    let valueToSet;
                    if (param.source === 'typed') {
                      valueToSet = param.value;
                    } else if (param.source === 'csv') {
                      valueToSet = trial[param.value];
                    }
                    
                    if (valueToSet !== undefined && valueToSet !== null) {
                      fieldArray[compIndex][propName] = valueToSet;
                    }
                  }
                }
              }
            } else {
              // Normal parameter (not nested survey question)
              if (param.source === 'typed' && param.value !== undefined && param.value !== null) {
                trial[key] = param.value;
              } else if (param.source === 'csv' && param.value !== undefined && param.value !== null) {
                trial[key] = trial[param.value];
              }
            }
          }
        });
      }
      
    },
    
    on_finish: function(data) {
    
    
      const branchDecision = window.ExpBuilderBranching.decide(
        data, [1796764095346], [], 1796764095346
      );
      window.ExpBuilderNavigation?.requestBranch(data, branchDecision);
  
  },};
window.ExpBuilderNavigation?.registerTrial(1796763405566, fix_1_timeline);



    
    const arrow_1_timeline = {
    type: DynamicPlugin, components: jsPsych.timelineVariable("components_arrow_1"),
response_components: jsPsych.timelineVariable("response_components_arrow_1"),

data: {
    rt: "rt_arrow_1",
    trial_id: 1796764095346,
    builder_id: 1796764095346,
    trial_name: "arrow_1",
    source_trial: jsPsych.timelineVariable("flanker_source_trial"),
    planned_iti_ms: jsPsych.timelineVariable("flanker_iti_ms"),
    isInLoop: true,
    branches: [1796764634712],
    branchConditions: [],
    defaultNextTrialId: 1796764634712,
  },
    
    on_start: function(trial) {
      // Then apply custom parameters from branching conditions (higher priority)
      const branchParameters = window.ExpBuilderNavigation?.takeParameters(trial.data?.builder_id ?? trial.data?.trial_id);

      if (branchParameters && typeof branchParameters === 'object') {
        Object.entries(branchParameters).forEach(([key, param]) => {
          if (param && param.source !== 'none') {
            // Parse key to check if it's a nested survey question
            const parts = key.split('::');
            
            if (parts.length === 4) {
              // Format: fieldType::componentName::survey_json::questionName
              const [fieldType, componentName, propName, questionName] = parts;
              
              if (fieldType && componentName && propName === 'survey_json' && questionName) {
                // Find the component by name in the field array
                const fieldArray = trial[fieldType];
                if (Array.isArray(fieldArray)) {
                  const compIndex = fieldArray.findIndex(c => c.name === componentName);
                  if (compIndex !== -1 && fieldArray[compIndex].survey_json) {
                    // Survey questions can live in a root "elements" array or
                    // inside "pages"; survey-core ignores page questions when
                    // both exist.
                    const findSurveyQuestion = (surveyJson, questionName) => {
                      if (!surveyJson) return undefined;
                      const lists = [];
                      if (Array.isArray(surveyJson.pages)) {
                        for (const page of surveyJson.pages) {
                          if (Array.isArray(page && page.elements)) lists.push(page.elements);
                        }
                      }
                      if (Array.isArray(surveyJson.elements)) lists.push(surveyJson.elements);
                      for (const list of lists) {
                        const found = list.find((item) => item && item.name === questionName);
                        if (found) return found;
                      }
                      return undefined;
                    };
                    const question = findSurveyQuestion(fieldArray[compIndex].survey_json, questionName);
                    
                    if (question) {
                      // Apply the override value (from typed or csv)
                      let valueToSet;
                      if (param.source === 'typed') {
                        valueToSet = String(param.value); // Convert to string for SurveyJS
                      } else if (param.source === 'csv') {
                        valueToSet = String(trial[param.value]); // Get from CSV column and convert to string
                      }
                      
                      if (valueToSet !== undefined && valueToSet !== null) {
                        question.defaultValue = valueToSet;
                      }
                    }
                  }
                }
              }
            } else if (parts.length === 3) {
              // Format: fieldType::componentName::property (for DynamicPlugin components)
              const [fieldType, componentName, propName] = parts;
              
              if (fieldType && componentName && propName) {
                // Find the component by name in the field array
                const fieldArray = trial[fieldType];
                if (Array.isArray(fieldArray)) {
                  const compIndex = fieldArray.findIndex(c => c.name === componentName);
                  if (compIndex !== -1) {
                    // Apply the override value (from typed or csv)
                    let valueToSet;
                    if (param.source === 'typed') {
                      valueToSet = param.value;
                    } else if (param.source === 'csv') {
                      valueToSet = trial[param.value];
                    }
                    
                    if (valueToSet !== undefined && valueToSet !== null) {
                      fieldArray[compIndex][propName] = valueToSet;
                    }
                  }
                }
              }
            } else {
              // Normal parameter (not nested survey question)
              if (param.source === 'typed' && param.value !== undefined && param.value !== null) {
                trial[key] = param.value;
              } else if (param.source === 'csv' && param.value !== undefined && param.value !== null) {
                trial[key] = trial[param.value];
              }
            }
          }
        });
      }
      
    },
    
    on_finish: function(data) {
      flankerScore(data, 1);
    
    
      const branchDecision = window.ExpBuilderBranching.decide(
        data, [1796764634712], [], 1796764634712
      );
      window.ExpBuilderNavigation?.requestBranch(data, branchDecision);
  
  },};
window.ExpBuilderNavigation?.registerTrial(1796764095346, arrow_1_timeline);



    
    const iti_1_timeline = {
    type: DynamicPlugin, components: jsPsych.timelineVariable("components_iti_1"),
response_components: jsPsych.timelineVariable("response_components_iti_1"),
trial_duration: jsPsych.timelineVariable("trial_duration_iti_1"),
data: {
    rt: "rt_iti_1",
    trial_id: 1796764634712,
    builder_id: 1796764634712,
    trial_name: "iti_1",
    isInLoop: true,
    branches: [1796766383738],
    branchConditions: [],
    defaultNextTrialId: 1796766383738,
  },
    
    on_start: function(trial) {
      // Then apply custom parameters from branching conditions (higher priority)
      const branchParameters = window.ExpBuilderNavigation?.takeParameters(trial.data?.builder_id ?? trial.data?.trial_id);

      if (branchParameters && typeof branchParameters === 'object') {
        Object.entries(branchParameters).forEach(([key, param]) => {
          if (param && param.source !== 'none') {
            // Parse key to check if it's a nested survey question
            const parts = key.split('::');
            
            if (parts.length === 4) {
              // Format: fieldType::componentName::survey_json::questionName
              const [fieldType, componentName, propName, questionName] = parts;
              
              if (fieldType && componentName && propName === 'survey_json' && questionName) {
                // Find the component by name in the field array
                const fieldArray = trial[fieldType];
                if (Array.isArray(fieldArray)) {
                  const compIndex = fieldArray.findIndex(c => c.name === componentName);
                  if (compIndex !== -1 && fieldArray[compIndex].survey_json) {
                    // Survey questions can live in a root "elements" array or
                    // inside "pages"; survey-core ignores page questions when
                    // both exist.
                    const findSurveyQuestion = (surveyJson, questionName) => {
                      if (!surveyJson) return undefined;
                      const lists = [];
                      if (Array.isArray(surveyJson.pages)) {
                        for (const page of surveyJson.pages) {
                          if (Array.isArray(page && page.elements)) lists.push(page.elements);
                        }
                      }
                      if (Array.isArray(surveyJson.elements)) lists.push(surveyJson.elements);
                      for (const list of lists) {
                        const found = list.find((item) => item && item.name === questionName);
                        if (found) return found;
                      }
                      return undefined;
                    };
                    const question = findSurveyQuestion(fieldArray[compIndex].survey_json, questionName);
                    
                    if (question) {
                      // Apply the override value (from typed or csv)
                      let valueToSet;
                      if (param.source === 'typed') {
                        valueToSet = String(param.value); // Convert to string for SurveyJS
                      } else if (param.source === 'csv') {
                        valueToSet = String(trial[param.value]); // Get from CSV column and convert to string
                      }
                      
                      if (valueToSet !== undefined && valueToSet !== null) {
                        question.defaultValue = valueToSet;
                      }
                    }
                  }
                }
              }
            } else if (parts.length === 3) {
              // Format: fieldType::componentName::property (for DynamicPlugin components)
              const [fieldType, componentName, propName] = parts;
              
              if (fieldType && componentName && propName) {
                // Find the component by name in the field array
                const fieldArray = trial[fieldType];
                if (Array.isArray(fieldArray)) {
                  const compIndex = fieldArray.findIndex(c => c.name === componentName);
                  if (compIndex !== -1) {
                    // Apply the override value (from typed or csv)
                    let valueToSet;
                    if (param.source === 'typed') {
                      valueToSet = param.value;
                    } else if (param.source === 'csv') {
                      valueToSet = trial[param.value];
                    }
                    
                    if (valueToSet !== undefined && valueToSet !== null) {
                      fieldArray[compIndex][propName] = valueToSet;
                    }
                  }
                }
              }
            } else {
              // Normal parameter (not nested survey question)
              if (param.source === 'typed' && param.value !== undefined && param.value !== null) {
                trial[key] = param.value;
              } else if (param.source === 'csv' && param.value !== undefined && param.value !== null) {
                trial[key] = trial[param.value];
              }
            }
          }
        });
      }
      
    },
    
    on_finish: function(data) {
    
    
      const branchDecision = window.ExpBuilderBranching.decide(
        data, [1796766383738], [], 1796766383738
      );
      window.ExpBuilderNavigation?.requestBranch(data, branchDecision);
  
  },};
window.ExpBuilderNavigation?.registerTrial(1796764634712, iti_1_timeline);

    const loop_1796763413792_procedure = {
      timeline: [fix_1_timeline, arrow_1_timeline, iti_1_timeline],
      timeline_variables: test_stimuli_loop_1796763413792.length ? test_stimuli_loop_1796763413792 : [{}],
      get repetitions() {
    return window.ExpBuilderNavigation?.remainingLoopRepetitions("loop_1796763413792", 1) ?? 1;
  },
  randomize_order: false,
  sample: { type: 'custom', fn: function(indices) {
    if (window.ExpBuilderNavigation) {
      return window.ExpBuilderNavigation.sampleLoop("loop_1796763413792", indices, true, false);
    }
    return jsPsych.randomization.shuffle(indices);
  } },
      

  data: {
    loop_id: "loop_1796763413792"
  },
};
window.ExpBuilderNavigation?.registerLoop("loop_1796763413792", loop_1796763413792_procedure, {"entryItemId":1796763405566,"nextItemId":null});
timeline.push(loop_1796763413792_procedure);



const test_stimuli_descanso_1 = [{components: [{ type: "TextComponent", coordinates: {"x":0,"y":0}, zIndex: 1, text: "Descanso", font_color: "#000000", font_family: "sans-serif", font_weight: "bold", font_style: "normal", text_align: "center", line_height: 1.5, background_color: "transparent", padding: "0px", border_radius: 0, border_color: "transparent", border_width: 0, name: "TextComponent_1", _font_size_runtime_vw: 3.90625 }],
response_components: [{ type: "ButtonResponseComponent", coordinates: {"x":0,"y":-50}, zIndex: 2, choices: ["Continuar"], button_color: "#ffffff", button_text_color: "#000000", button_border_radius: 10, button_border_color: "#000000", button_border_width: 1, button_padding: "6px 14px", name: "ButtonResponseComponent_1", _button_font_size_runtime_vw: 1.5625, component_id: "ButtonResponseComponent-1796766474807" }]}];
    const descanso_1_timeline = {
    type: DynamicPlugin, components: jsPsych.timelineVariable("components"),
response_components: jsPsych.timelineVariable("response_components"),

data: {
    rt: "rt",
    trial_id: 1796766383738,
    builder_id: 1796766383738,
    trial_name: "descanso_1",
    
    branches: [1796766502447],
    branchConditions: [],
    defaultNextTrialId: 1796766502447,
  },
    
    on_start: function(trial) {
      // Then apply custom parameters from branching conditions (higher priority)
      const branchParameters = window.ExpBuilderNavigation?.takeParameters(trial.data?.builder_id ?? trial.data?.trial_id);

      if (branchParameters && typeof branchParameters === 'object') {
        Object.entries(branchParameters).forEach(([key, param]) => {
          if (param && param.source !== 'none') {
            // Parse key to check if it's a nested survey question
            const parts = key.split('::');
            
            if (parts.length === 4) {
              // Format: fieldType::componentName::survey_json::questionName
              const [fieldType, componentName, propName, questionName] = parts;
              
              if (fieldType && componentName && propName === 'survey_json' && questionName) {
                // Find the component by name in the field array
                const fieldArray = trial[fieldType];
                if (Array.isArray(fieldArray)) {
                  const compIndex = fieldArray.findIndex(c => c.name === componentName);
                  if (compIndex !== -1 && fieldArray[compIndex].survey_json) {
                    // Survey questions can live in a root "elements" array or
                    // inside "pages"; survey-core ignores page questions when
                    // both exist.
                    const findSurveyQuestion = (surveyJson, questionName) => {
                      if (!surveyJson) return undefined;
                      const lists = [];
                      if (Array.isArray(surveyJson.pages)) {
                        for (const page of surveyJson.pages) {
                          if (Array.isArray(page && page.elements)) lists.push(page.elements);
                        }
                      }
                      if (Array.isArray(surveyJson.elements)) lists.push(surveyJson.elements);
                      for (const list of lists) {
                        const found = list.find((item) => item && item.name === questionName);
                        if (found) return found;
                      }
                      return undefined;
                    };
                    const question = findSurveyQuestion(fieldArray[compIndex].survey_json, questionName);
                    
                    if (question) {
                      // Apply the override value (from typed or csv)
                      let valueToSet;
                      if (param.source === 'typed') {
                        valueToSet = String(param.value); // Convert to string for SurveyJS
                      } else if (param.source === 'csv') {
                        valueToSet = String(trial[param.value]); // Get from CSV column and convert to string
                      }
                      
                      if (valueToSet !== undefined && valueToSet !== null) {
                        question.defaultValue = valueToSet;
                      }
                    }
                  }
                }
              }
            } else if (parts.length === 3) {
              // Format: fieldType::componentName::property (for DynamicPlugin components)
              const [fieldType, componentName, propName] = parts;
              
              if (fieldType && componentName && propName) {
                // Find the component by name in the field array
                const fieldArray = trial[fieldType];
                if (Array.isArray(fieldArray)) {
                  const compIndex = fieldArray.findIndex(c => c.name === componentName);
                  if (compIndex !== -1) {
                    // Apply the override value (from typed or csv)
                    let valueToSet;
                    if (param.source === 'typed') {
                      valueToSet = param.value;
                    } else if (param.source === 'csv') {
                      valueToSet = trial[param.value];
                    }
                    
                    if (valueToSet !== undefined && valueToSet !== null) {
                      fieldArray[compIndex][propName] = valueToSet;
                    }
                  }
                }
              }
            } else {
              // Normal parameter (not nested survey question)
              if (param.source === 'typed' && param.value !== undefined && param.value !== null) {
                trial[key] = param.value;
              } else if (param.source === 'csv' && param.value !== undefined && param.value !== null) {
                trial[key] = trial[param.value];
              }
            }
          }
        });
      }
      
    },
    
    on_finish: function(data) {
    
    
      const branchDecision = window.ExpBuilderBranching.decide(
        data, [1796766502447], [], 1796766502447
      );
      window.ExpBuilderNavigation?.requestBranch(data, branchDecision);
  
  },};
    const descanso_1_procedure = {
    timeline: 
    [descanso_1_timeline],
    timeline_variables: test_stimuli_descanso_1,
    };
    timeline.push(descanso_1_procedure);
  
window.ExpBuilderNavigation?.registerTrial(1796766383738, descanso_1_procedure);



    const test_stimuli_loop_1796766530661 = [
  {
    "components_fix_2": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_2": [],
    "trial_duration_fix_2": 1700,
    "components_arrow_2": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_incongruent_left.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_2": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796766971700",
        "correct_response": "x"
      }
    ],
    "components_iti_2": [],
    "response_components_iti_2": [],
    "trial_duration_iti_2": 600,
    "flanker_source_trial": 1,
    "flanker_congruency": "incongruent",
    "flanker_correct_key": "x",
    "flanker_iti_ms": 600
  },
  {
    "components_fix_2": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_2": [],
    "trial_duration_fix_2": 1700,
    "components_arrow_2": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_congruent_left.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_2": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796766971700",
        "correct_response": "x"
      }
    ],
    "components_iti_2": [],
    "response_components_iti_2": [],
    "trial_duration_iti_2": 600,
    "flanker_source_trial": 2,
    "flanker_congruency": "congruent",
    "flanker_correct_key": "x",
    "flanker_iti_ms": 600
  },
  {
    "components_fix_2": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_2": [],
    "trial_duration_fix_2": 1700,
    "components_arrow_2": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_incongruent_right.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_2": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796766971700",
        "correct_response": "m"
      }
    ],
    "components_iti_2": [],
    "response_components_iti_2": [],
    "trial_duration_iti_2": 1000,
    "flanker_source_trial": 3,
    "flanker_congruency": "incongruent",
    "flanker_correct_key": "m",
    "flanker_iti_ms": 1000
  },
  {
    "components_fix_2": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_2": [],
    "trial_duration_fix_2": 1700,
    "components_arrow_2": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_incongruent_right.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_2": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796766971700",
        "correct_response": "m"
      }
    ],
    "components_iti_2": [],
    "response_components_iti_2": [],
    "trial_duration_iti_2": 400,
    "flanker_source_trial": 4,
    "flanker_congruency": "incongruent",
    "flanker_correct_key": "m",
    "flanker_iti_ms": 400
  },
  {
    "components_fix_2": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_2": [],
    "trial_duration_fix_2": 1700,
    "components_arrow_2": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_incongruent_left.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_2": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796766971700",
        "correct_response": "x"
      }
    ],
    "components_iti_2": [],
    "response_components_iti_2": [],
    "trial_duration_iti_2": 1000,
    "flanker_source_trial": 5,
    "flanker_congruency": "incongruent",
    "flanker_correct_key": "x",
    "flanker_iti_ms": 1000
  },
  {
    "components_fix_2": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_2": [],
    "trial_duration_fix_2": 1700,
    "components_arrow_2": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_congruent_right.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_2": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796766971700",
        "correct_response": "m"
      }
    ],
    "components_iti_2": [],
    "response_components_iti_2": [],
    "trial_duration_iti_2": 600,
    "flanker_source_trial": 6,
    "flanker_congruency": "congruent",
    "flanker_correct_key": "m",
    "flanker_iti_ms": 600
  },
  {
    "components_fix_2": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_2": [],
    "trial_duration_fix_2": 1700,
    "components_arrow_2": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_incongruent_left.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_2": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796766971700",
        "correct_response": "x"
      }
    ],
    "components_iti_2": [],
    "response_components_iti_2": [],
    "trial_duration_iti_2": 1000,
    "flanker_source_trial": 7,
    "flanker_congruency": "incongruent",
    "flanker_correct_key": "x",
    "flanker_iti_ms": 1000
  },
  {
    "components_fix_2": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_2": [],
    "trial_duration_fix_2": 1700,
    "components_arrow_2": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_congruent_right.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_2": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796766971700",
        "correct_response": "m"
      }
    ],
    "components_iti_2": [],
    "response_components_iti_2": [],
    "trial_duration_iti_2": 800,
    "flanker_source_trial": 8,
    "flanker_congruency": "congruent",
    "flanker_correct_key": "m",
    "flanker_iti_ms": 800
  },
  {
    "components_fix_2": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_2": [],
    "trial_duration_fix_2": 1700,
    "components_arrow_2": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_incongruent_left.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_2": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796766971700",
        "correct_response": "x"
      }
    ],
    "components_iti_2": [],
    "response_components_iti_2": [],
    "trial_duration_iti_2": 400,
    "flanker_source_trial": 9,
    "flanker_congruency": "incongruent",
    "flanker_correct_key": "x",
    "flanker_iti_ms": 400
  },
  {
    "components_fix_2": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_2": [],
    "trial_duration_fix_2": 1700,
    "components_arrow_2": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_incongruent_left.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_2": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796766971700",
        "correct_response": "x"
      }
    ],
    "components_iti_2": [],
    "response_components_iti_2": [],
    "trial_duration_iti_2": 800,
    "flanker_source_trial": 10,
    "flanker_congruency": "incongruent",
    "flanker_correct_key": "x",
    "flanker_iti_ms": 800
  },
  {
    "components_fix_2": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_2": [],
    "trial_duration_fix_2": 1700,
    "components_arrow_2": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_congruent_left.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_2": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796766971700",
        "correct_response": "x"
      }
    ],
    "components_iti_2": [],
    "response_components_iti_2": [],
    "trial_duration_iti_2": 600,
    "flanker_source_trial": 11,
    "flanker_congruency": "congruent",
    "flanker_correct_key": "x",
    "flanker_iti_ms": 600
  },
  {
    "components_fix_2": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_2": [],
    "trial_duration_fix_2": 1700,
    "components_arrow_2": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_incongruent_left.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_2": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796766971700",
        "correct_response": "x"
      }
    ],
    "components_iti_2": [],
    "response_components_iti_2": [],
    "trial_duration_iti_2": 800,
    "flanker_source_trial": 12,
    "flanker_congruency": "incongruent",
    "flanker_correct_key": "x",
    "flanker_iti_ms": 800
  },
  {
    "components_fix_2": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_2": [],
    "trial_duration_fix_2": 1700,
    "components_arrow_2": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_incongruent_right.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_2": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796766971700",
        "correct_response": "m"
      }
    ],
    "components_iti_2": [],
    "response_components_iti_2": [],
    "trial_duration_iti_2": 800,
    "flanker_source_trial": 13,
    "flanker_congruency": "incongruent",
    "flanker_correct_key": "m",
    "flanker_iti_ms": 800
  },
  {
    "components_fix_2": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_2": [],
    "trial_duration_fix_2": 1700,
    "components_arrow_2": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_congruent_right.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_2": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796766971700",
        "correct_response": "m"
      }
    ],
    "components_iti_2": [],
    "response_components_iti_2": [],
    "trial_duration_iti_2": 600,
    "flanker_source_trial": 14,
    "flanker_congruency": "congruent",
    "flanker_correct_key": "m",
    "flanker_iti_ms": 600
  },
  {
    "components_fix_2": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_2": [],
    "trial_duration_fix_2": 1700,
    "components_arrow_2": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_congruent_right.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_2": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796766971700",
        "correct_response": "m"
      }
    ],
    "components_iti_2": [],
    "response_components_iti_2": [],
    "trial_duration_iti_2": 400,
    "flanker_source_trial": 15,
    "flanker_congruency": "congruent",
    "flanker_correct_key": "m",
    "flanker_iti_ms": 400
  },
  {
    "components_fix_2": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_2": [],
    "trial_duration_fix_2": 1700,
    "components_arrow_2": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_congruent_left.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_2": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796766971700",
        "correct_response": "x"
      }
    ],
    "components_iti_2": [],
    "response_components_iti_2": [],
    "trial_duration_iti_2": 800,
    "flanker_source_trial": 16,
    "flanker_congruency": "congruent",
    "flanker_correct_key": "x",
    "flanker_iti_ms": 800
  },
  {
    "components_fix_2": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_2": [],
    "trial_duration_fix_2": 1700,
    "components_arrow_2": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_incongruent_right.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_2": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796766971700",
        "correct_response": "m"
      }
    ],
    "components_iti_2": [],
    "response_components_iti_2": [],
    "trial_duration_iti_2": 1000,
    "flanker_source_trial": 17,
    "flanker_congruency": "incongruent",
    "flanker_correct_key": "m",
    "flanker_iti_ms": 1000
  },
  {
    "components_fix_2": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_2": [],
    "trial_duration_fix_2": 1700,
    "components_arrow_2": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_congruent_left.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_2": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796766971700",
        "correct_response": "x"
      }
    ],
    "components_iti_2": [],
    "response_components_iti_2": [],
    "trial_duration_iti_2": 400,
    "flanker_source_trial": 18,
    "flanker_congruency": "congruent",
    "flanker_correct_key": "x",
    "flanker_iti_ms": 400
  },
  {
    "components_fix_2": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_2": [],
    "trial_duration_fix_2": 1700,
    "components_arrow_2": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_incongruent_right.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_2": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796766971700",
        "correct_response": "m"
      }
    ],
    "components_iti_2": [],
    "response_components_iti_2": [],
    "trial_duration_iti_2": 400,
    "flanker_source_trial": 19,
    "flanker_congruency": "incongruent",
    "flanker_correct_key": "m",
    "flanker_iti_ms": 400
  },
  {
    "components_fix_2": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_2": [],
    "trial_duration_fix_2": 1700,
    "components_arrow_2": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_congruent_right.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_2": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796766971700",
        "correct_response": "m"
      }
    ],
    "components_iti_2": [],
    "response_components_iti_2": [],
    "trial_duration_iti_2": 800,
    "flanker_source_trial": 20,
    "flanker_congruency": "congruent",
    "flanker_correct_key": "m",
    "flanker_iti_ms": 800
  },
  {
    "components_fix_2": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_2": [],
    "trial_duration_fix_2": 1700,
    "components_arrow_2": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_congruent_right.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_2": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796766971700",
        "correct_response": "m"
      }
    ],
    "components_iti_2": [],
    "response_components_iti_2": [],
    "trial_duration_iti_2": 1000,
    "flanker_source_trial": 21,
    "flanker_congruency": "congruent",
    "flanker_correct_key": "m",
    "flanker_iti_ms": 1000
  },
  {
    "components_fix_2": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_2": [],
    "trial_duration_fix_2": 1700,
    "components_arrow_2": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_congruent_left.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_2": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796766971700",
        "correct_response": "x"
      }
    ],
    "components_iti_2": [],
    "response_components_iti_2": [],
    "trial_duration_iti_2": 400,
    "flanker_source_trial": 22,
    "flanker_congruency": "congruent",
    "flanker_correct_key": "x",
    "flanker_iti_ms": 400
  },
  {
    "components_fix_2": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_2": [],
    "trial_duration_fix_2": 1700,
    "components_arrow_2": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_congruent_left.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_2": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796766971700",
        "correct_response": "x"
      }
    ],
    "components_iti_2": [],
    "response_components_iti_2": [],
    "trial_duration_iti_2": 1000,
    "flanker_source_trial": 23,
    "flanker_congruency": "congruent",
    "flanker_correct_key": "x",
    "flanker_iti_ms": 1000
  },
  {
    "components_fix_2": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_2": [],
    "trial_duration_fix_2": 1700,
    "components_arrow_2": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_incongruent_right.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_2": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796766971700",
        "correct_response": "m"
      }
    ],
    "components_iti_2": [],
    "response_components_iti_2": [],
    "trial_duration_iti_2": 600,
    "flanker_source_trial": 24,
    "flanker_congruency": "incongruent",
    "flanker_correct_key": "m",
    "flanker_iti_ms": 600
  }
];
    
    
    const fix_2_timeline = {
    type: DynamicPlugin, components: jsPsych.timelineVariable("components_fix_2"),
response_components: jsPsych.timelineVariable("response_components_fix_2"),
trial_duration: jsPsych.timelineVariable("trial_duration_fix_2"),
data: {
    rt: "rt_fix_2",
    trial_id: 1796766502447,
    builder_id: 1796766502447,
    trial_name: "fix_2",
    isInLoop: true,
    branches: [1796766920124],
    branchConditions: [],
    defaultNextTrialId: 1796766920124,
  },
    
    on_start: function(trial) {
      // Then apply custom parameters from branching conditions (higher priority)
      const branchParameters = window.ExpBuilderNavigation?.takeParameters(trial.data?.builder_id ?? trial.data?.trial_id);

      if (branchParameters && typeof branchParameters === 'object') {
        Object.entries(branchParameters).forEach(([key, param]) => {
          if (param && param.source !== 'none') {
            // Parse key to check if it's a nested survey question
            const parts = key.split('::');
            
            if (parts.length === 4) {
              // Format: fieldType::componentName::survey_json::questionName
              const [fieldType, componentName, propName, questionName] = parts;
              
              if (fieldType && componentName && propName === 'survey_json' && questionName) {
                // Find the component by name in the field array
                const fieldArray = trial[fieldType];
                if (Array.isArray(fieldArray)) {
                  const compIndex = fieldArray.findIndex(c => c.name === componentName);
                  if (compIndex !== -1 && fieldArray[compIndex].survey_json) {
                    // Survey questions can live in a root "elements" array or
                    // inside "pages"; survey-core ignores page questions when
                    // both exist.
                    const findSurveyQuestion = (surveyJson, questionName) => {
                      if (!surveyJson) return undefined;
                      const lists = [];
                      if (Array.isArray(surveyJson.pages)) {
                        for (const page of surveyJson.pages) {
                          if (Array.isArray(page && page.elements)) lists.push(page.elements);
                        }
                      }
                      if (Array.isArray(surveyJson.elements)) lists.push(surveyJson.elements);
                      for (const list of lists) {
                        const found = list.find((item) => item && item.name === questionName);
                        if (found) return found;
                      }
                      return undefined;
                    };
                    const question = findSurveyQuestion(fieldArray[compIndex].survey_json, questionName);
                    
                    if (question) {
                      // Apply the override value (from typed or csv)
                      let valueToSet;
                      if (param.source === 'typed') {
                        valueToSet = String(param.value); // Convert to string for SurveyJS
                      } else if (param.source === 'csv') {
                        valueToSet = String(trial[param.value]); // Get from CSV column and convert to string
                      }
                      
                      if (valueToSet !== undefined && valueToSet !== null) {
                        question.defaultValue = valueToSet;
                      }
                    }
                  }
                }
              }
            } else if (parts.length === 3) {
              // Format: fieldType::componentName::property (for DynamicPlugin components)
              const [fieldType, componentName, propName] = parts;
              
              if (fieldType && componentName && propName) {
                // Find the component by name in the field array
                const fieldArray = trial[fieldType];
                if (Array.isArray(fieldArray)) {
                  const compIndex = fieldArray.findIndex(c => c.name === componentName);
                  if (compIndex !== -1) {
                    // Apply the override value (from typed or csv)
                    let valueToSet;
                    if (param.source === 'typed') {
                      valueToSet = param.value;
                    } else if (param.source === 'csv') {
                      valueToSet = trial[param.value];
                    }
                    
                    if (valueToSet !== undefined && valueToSet !== null) {
                      fieldArray[compIndex][propName] = valueToSet;
                    }
                  }
                }
              }
            } else {
              // Normal parameter (not nested survey question)
              if (param.source === 'typed' && param.value !== undefined && param.value !== null) {
                trial[key] = param.value;
              } else if (param.source === 'csv' && param.value !== undefined && param.value !== null) {
                trial[key] = trial[param.value];
              }
            }
          }
        });
      }
      
    },
    
    on_finish: function(data) {
    
    
      const branchDecision = window.ExpBuilderBranching.decide(
        data, [1796766920124], [], 1796766920124
      );
      window.ExpBuilderNavigation?.requestBranch(data, branchDecision);
  
  },};
window.ExpBuilderNavigation?.registerTrial(1796766502447, fix_2_timeline);



    
    const arrow_2_timeline = {
    type: DynamicPlugin, components: jsPsych.timelineVariable("components_arrow_2"),
response_components: jsPsych.timelineVariable("response_components_arrow_2"),

data: {
    rt: "rt_arrow_2",
    trial_id: 1796766920124,
    builder_id: 1796766920124,
    trial_name: "arrow_2",
    source_trial: jsPsych.timelineVariable("flanker_source_trial"),
    planned_iti_ms: jsPsych.timelineVariable("flanker_iti_ms"),
    isInLoop: true,
    branches: [1796767034347],
    branchConditions: [],
    defaultNextTrialId: 1796767034347,
  },
    
    on_start: function(trial) {
      // Then apply custom parameters from branching conditions (higher priority)
      const branchParameters = window.ExpBuilderNavigation?.takeParameters(trial.data?.builder_id ?? trial.data?.trial_id);

      if (branchParameters && typeof branchParameters === 'object') {
        Object.entries(branchParameters).forEach(([key, param]) => {
          if (param && param.source !== 'none') {
            // Parse key to check if it's a nested survey question
            const parts = key.split('::');
            
            if (parts.length === 4) {
              // Format: fieldType::componentName::survey_json::questionName
              const [fieldType, componentName, propName, questionName] = parts;
              
              if (fieldType && componentName && propName === 'survey_json' && questionName) {
                // Find the component by name in the field array
                const fieldArray = trial[fieldType];
                if (Array.isArray(fieldArray)) {
                  const compIndex = fieldArray.findIndex(c => c.name === componentName);
                  if (compIndex !== -1 && fieldArray[compIndex].survey_json) {
                    // Survey questions can live in a root "elements" array or
                    // inside "pages"; survey-core ignores page questions when
                    // both exist.
                    const findSurveyQuestion = (surveyJson, questionName) => {
                      if (!surveyJson) return undefined;
                      const lists = [];
                      if (Array.isArray(surveyJson.pages)) {
                        for (const page of surveyJson.pages) {
                          if (Array.isArray(page && page.elements)) lists.push(page.elements);
                        }
                      }
                      if (Array.isArray(surveyJson.elements)) lists.push(surveyJson.elements);
                      for (const list of lists) {
                        const found = list.find((item) => item && item.name === questionName);
                        if (found) return found;
                      }
                      return undefined;
                    };
                    const question = findSurveyQuestion(fieldArray[compIndex].survey_json, questionName);
                    
                    if (question) {
                      // Apply the override value (from typed or csv)
                      let valueToSet;
                      if (param.source === 'typed') {
                        valueToSet = String(param.value); // Convert to string for SurveyJS
                      } else if (param.source === 'csv') {
                        valueToSet = String(trial[param.value]); // Get from CSV column and convert to string
                      }
                      
                      if (valueToSet !== undefined && valueToSet !== null) {
                        question.defaultValue = valueToSet;
                      }
                    }
                  }
                }
              }
            } else if (parts.length === 3) {
              // Format: fieldType::componentName::property (for DynamicPlugin components)
              const [fieldType, componentName, propName] = parts;
              
              if (fieldType && componentName && propName) {
                // Find the component by name in the field array
                const fieldArray = trial[fieldType];
                if (Array.isArray(fieldArray)) {
                  const compIndex = fieldArray.findIndex(c => c.name === componentName);
                  if (compIndex !== -1) {
                    // Apply the override value (from typed or csv)
                    let valueToSet;
                    if (param.source === 'typed') {
                      valueToSet = param.value;
                    } else if (param.source === 'csv') {
                      valueToSet = trial[param.value];
                    }
                    
                    if (valueToSet !== undefined && valueToSet !== null) {
                      fieldArray[compIndex][propName] = valueToSet;
                    }
                  }
                }
              }
            } else {
              // Normal parameter (not nested survey question)
              if (param.source === 'typed' && param.value !== undefined && param.value !== null) {
                trial[key] = param.value;
              } else if (param.source === 'csv' && param.value !== undefined && param.value !== null) {
                trial[key] = trial[param.value];
              }
            }
          }
        });
      }
      
    },
    
    on_finish: function(data) {
      flankerScore(data, 2);
    
    
      const branchDecision = window.ExpBuilderBranching.decide(
        data, [1796767034347], [], 1796767034347
      );
      window.ExpBuilderNavigation?.requestBranch(data, branchDecision);
  
  },};
window.ExpBuilderNavigation?.registerTrial(1796766920124, arrow_2_timeline);



    
    const iti_2_timeline = {
    type: DynamicPlugin, components: jsPsych.timelineVariable("components_iti_2"),
response_components: jsPsych.timelineVariable("response_components_iti_2"),
trial_duration: jsPsych.timelineVariable("trial_duration_iti_2"),
data: {
    rt: "rt_iti_2",
    trial_id: 1796767034347,
    builder_id: 1796767034347,
    trial_name: "iti_2",
    isInLoop: true,
    branches: [1796767088184],
    branchConditions: [],
    defaultNextTrialId: 1796767088184,
  },
    
    on_start: function(trial) {
      // Then apply custom parameters from branching conditions (higher priority)
      const branchParameters = window.ExpBuilderNavigation?.takeParameters(trial.data?.builder_id ?? trial.data?.trial_id);

      if (branchParameters && typeof branchParameters === 'object') {
        Object.entries(branchParameters).forEach(([key, param]) => {
          if (param && param.source !== 'none') {
            // Parse key to check if it's a nested survey question
            const parts = key.split('::');
            
            if (parts.length === 4) {
              // Format: fieldType::componentName::survey_json::questionName
              const [fieldType, componentName, propName, questionName] = parts;
              
              if (fieldType && componentName && propName === 'survey_json' && questionName) {
                // Find the component by name in the field array
                const fieldArray = trial[fieldType];
                if (Array.isArray(fieldArray)) {
                  const compIndex = fieldArray.findIndex(c => c.name === componentName);
                  if (compIndex !== -1 && fieldArray[compIndex].survey_json) {
                    // Survey questions can live in a root "elements" array or
                    // inside "pages"; survey-core ignores page questions when
                    // both exist.
                    const findSurveyQuestion = (surveyJson, questionName) => {
                      if (!surveyJson) return undefined;
                      const lists = [];
                      if (Array.isArray(surveyJson.pages)) {
                        for (const page of surveyJson.pages) {
                          if (Array.isArray(page && page.elements)) lists.push(page.elements);
                        }
                      }
                      if (Array.isArray(surveyJson.elements)) lists.push(surveyJson.elements);
                      for (const list of lists) {
                        const found = list.find((item) => item && item.name === questionName);
                        if (found) return found;
                      }
                      return undefined;
                    };
                    const question = findSurveyQuestion(fieldArray[compIndex].survey_json, questionName);
                    
                    if (question) {
                      // Apply the override value (from typed or csv)
                      let valueToSet;
                      if (param.source === 'typed') {
                        valueToSet = String(param.value); // Convert to string for SurveyJS
                      } else if (param.source === 'csv') {
                        valueToSet = String(trial[param.value]); // Get from CSV column and convert to string
                      }
                      
                      if (valueToSet !== undefined && valueToSet !== null) {
                        question.defaultValue = valueToSet;
                      }
                    }
                  }
                }
              }
            } else if (parts.length === 3) {
              // Format: fieldType::componentName::property (for DynamicPlugin components)
              const [fieldType, componentName, propName] = parts;
              
              if (fieldType && componentName && propName) {
                // Find the component by name in the field array
                const fieldArray = trial[fieldType];
                if (Array.isArray(fieldArray)) {
                  const compIndex = fieldArray.findIndex(c => c.name === componentName);
                  if (compIndex !== -1) {
                    // Apply the override value (from typed or csv)
                    let valueToSet;
                    if (param.source === 'typed') {
                      valueToSet = param.value;
                    } else if (param.source === 'csv') {
                      valueToSet = trial[param.value];
                    }
                    
                    if (valueToSet !== undefined && valueToSet !== null) {
                      fieldArray[compIndex][propName] = valueToSet;
                    }
                  }
                }
              }
            } else {
              // Normal parameter (not nested survey question)
              if (param.source === 'typed' && param.value !== undefined && param.value !== null) {
                trial[key] = param.value;
              } else if (param.source === 'csv' && param.value !== undefined && param.value !== null) {
                trial[key] = trial[param.value];
              }
            }
          }
        });
      }
      
    },
    
    on_finish: function(data) {
    
    
      const branchDecision = window.ExpBuilderBranching.decide(
        data, [1796767088184], [], 1796767088184
      );
      window.ExpBuilderNavigation?.requestBranch(data, branchDecision);
  
  },};
window.ExpBuilderNavigation?.registerTrial(1796767034347, iti_2_timeline);

    const loop_1796766530661_procedure = {
      timeline: [fix_2_timeline, arrow_2_timeline, iti_2_timeline],
      timeline_variables: test_stimuli_loop_1796766530661.length ? test_stimuli_loop_1796766530661 : [{}],
      get repetitions() {
    return window.ExpBuilderNavigation?.remainingLoopRepetitions("loop_1796766530661", 1) ?? 1;
  },
  randomize_order: false,
  sample: { type: 'custom', fn: function(indices) {
    if (window.ExpBuilderNavigation) {
      return window.ExpBuilderNavigation.sampleLoop("loop_1796766530661", indices, true, false);
    }
    return jsPsych.randomization.shuffle(indices);
  } },
      

  data: {
    loop_id: "loop_1796766530661"
  },
};
window.ExpBuilderNavigation?.registerLoop("loop_1796766530661", loop_1796766530661_procedure, {"entryItemId":1796766502447,"nextItemId":null});
timeline.push(loop_1796766530661_procedure);



const test_stimuli_descanso_2 = [{components: [{ type: "TextComponent", coordinates: {"x":0,"y":0}, zIndex: 1, text: "Descanso", font_color: "#000000", font_family: "sans-serif", font_weight: "bold", font_style: "normal", text_align: "center", line_height: 1.5, background_color: "transparent", padding: "0px", border_radius: 0, border_color: "transparent", border_width: 0, name: "TextComponent_1", _font_size_runtime_vw: 3.90625 }],
response_components: [{ type: "ButtonResponseComponent", coordinates: {"x":0,"y":-50}, zIndex: 2, choices: ["Continuar"], button_color: "#ffffff", button_text_color: "#000000", button_border_radius: 10, button_border_color: "#000000", button_border_width: 1, button_padding: "6px 14px", name: "ButtonResponseComponent_1", _button_font_size_runtime_vw: 1.484375, component_id: "ButtonResponseComponent-1796767123674" }]}];
    const descanso_2_timeline = {
    type: DynamicPlugin, components: jsPsych.timelineVariable("components"),
response_components: jsPsych.timelineVariable("response_components"),

data: {
    rt: "rt",
    trial_id: 1796767088184,
    builder_id: 1796767088184,
    trial_name: "descanso_2",
    
    branches: [1796767166545],
    branchConditions: [],
    defaultNextTrialId: 1796767166545,
  },
    
    on_start: function(trial) {
      // Then apply custom parameters from branching conditions (higher priority)
      const branchParameters = window.ExpBuilderNavigation?.takeParameters(trial.data?.builder_id ?? trial.data?.trial_id);

      if (branchParameters && typeof branchParameters === 'object') {
        Object.entries(branchParameters).forEach(([key, param]) => {
          if (param && param.source !== 'none') {
            // Parse key to check if it's a nested survey question
            const parts = key.split('::');
            
            if (parts.length === 4) {
              // Format: fieldType::componentName::survey_json::questionName
              const [fieldType, componentName, propName, questionName] = parts;
              
              if (fieldType && componentName && propName === 'survey_json' && questionName) {
                // Find the component by name in the field array
                const fieldArray = trial[fieldType];
                if (Array.isArray(fieldArray)) {
                  const compIndex = fieldArray.findIndex(c => c.name === componentName);
                  if (compIndex !== -1 && fieldArray[compIndex].survey_json) {
                    // Survey questions can live in a root "elements" array or
                    // inside "pages"; survey-core ignores page questions when
                    // both exist.
                    const findSurveyQuestion = (surveyJson, questionName) => {
                      if (!surveyJson) return undefined;
                      const lists = [];
                      if (Array.isArray(surveyJson.pages)) {
                        for (const page of surveyJson.pages) {
                          if (Array.isArray(page && page.elements)) lists.push(page.elements);
                        }
                      }
                      if (Array.isArray(surveyJson.elements)) lists.push(surveyJson.elements);
                      for (const list of lists) {
                        const found = list.find((item) => item && item.name === questionName);
                        if (found) return found;
                      }
                      return undefined;
                    };
                    const question = findSurveyQuestion(fieldArray[compIndex].survey_json, questionName);
                    
                    if (question) {
                      // Apply the override value (from typed or csv)
                      let valueToSet;
                      if (param.source === 'typed') {
                        valueToSet = String(param.value); // Convert to string for SurveyJS
                      } else if (param.source === 'csv') {
                        valueToSet = String(trial[param.value]); // Get from CSV column and convert to string
                      }
                      
                      if (valueToSet !== undefined && valueToSet !== null) {
                        question.defaultValue = valueToSet;
                      }
                    }
                  }
                }
              }
            } else if (parts.length === 3) {
              // Format: fieldType::componentName::property (for DynamicPlugin components)
              const [fieldType, componentName, propName] = parts;
              
              if (fieldType && componentName && propName) {
                // Find the component by name in the field array
                const fieldArray = trial[fieldType];
                if (Array.isArray(fieldArray)) {
                  const compIndex = fieldArray.findIndex(c => c.name === componentName);
                  if (compIndex !== -1) {
                    // Apply the override value (from typed or csv)
                    let valueToSet;
                    if (param.source === 'typed') {
                      valueToSet = param.value;
                    } else if (param.source === 'csv') {
                      valueToSet = trial[param.value];
                    }
                    
                    if (valueToSet !== undefined && valueToSet !== null) {
                      fieldArray[compIndex][propName] = valueToSet;
                    }
                  }
                }
              }
            } else {
              // Normal parameter (not nested survey question)
              if (param.source === 'typed' && param.value !== undefined && param.value !== null) {
                trial[key] = param.value;
              } else if (param.source === 'csv' && param.value !== undefined && param.value !== null) {
                trial[key] = trial[param.value];
              }
            }
          }
        });
      }
      
    },
    
    on_finish: function(data) {
    
    
      const branchDecision = window.ExpBuilderBranching.decide(
        data, [1796767166545], [], 1796767166545
      );
      window.ExpBuilderNavigation?.requestBranch(data, branchDecision);
  
  },};
    const descanso_2_procedure = {
    timeline: 
    [descanso_2_timeline],
    timeline_variables: test_stimuli_descanso_2,
    };
    timeline.push(descanso_2_procedure);
  
window.ExpBuilderNavigation?.registerTrial(1796767088184, descanso_2_procedure);



    const test_stimuli_loop_1796767177318 = [
  {
    "components_fix_3": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_3": [],
    "trial_duration_fix_3": 1700,
    "response_ends_trial_fix_3": false,
    "components_arrow_3": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_incongruent_left.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_3": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796767796746",
        "correct_response": "x"
      }
    ],
    "components_iti_3": [],
    "response_components_iti_3": [],
    "trial_duration_iti_3": 600,
    "response_ends_trial_iti_3": false,
    "flanker_source_trial": 1,
    "flanker_congruency": "incongruent",
    "flanker_correct_key": "x",
    "flanker_iti_ms": 600
  },
  {
    "components_fix_3": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_3": [],
    "trial_duration_fix_3": 1700,
    "response_ends_trial_fix_3": false,
    "components_arrow_3": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_congruent_left.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_3": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796767796746",
        "correct_response": "x"
      }
    ],
    "components_iti_3": [],
    "response_components_iti_3": [],
    "trial_duration_iti_3": 600,
    "response_ends_trial_iti_3": false,
    "flanker_source_trial": 2,
    "flanker_congruency": "congruent",
    "flanker_correct_key": "x",
    "flanker_iti_ms": 600
  },
  {
    "components_fix_3": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_3": [],
    "trial_duration_fix_3": 1700,
    "response_ends_trial_fix_3": false,
    "components_arrow_3": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_incongruent_right.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_3": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796767796746",
        "correct_response": "m"
      }
    ],
    "components_iti_3": [],
    "response_components_iti_3": [],
    "trial_duration_iti_3": 1000,
    "response_ends_trial_iti_3": false,
    "flanker_source_trial": 3,
    "flanker_congruency": "incongruent",
    "flanker_correct_key": "m",
    "flanker_iti_ms": 1000
  },
  {
    "components_fix_3": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_3": [],
    "trial_duration_fix_3": 1700,
    "response_ends_trial_fix_3": false,
    "components_arrow_3": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_incongruent_right.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_3": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796767796746",
        "correct_response": "m"
      }
    ],
    "components_iti_3": [],
    "response_components_iti_3": [],
    "trial_duration_iti_3": 400,
    "response_ends_trial_iti_3": false,
    "flanker_source_trial": 4,
    "flanker_congruency": "incongruent",
    "flanker_correct_key": "m",
    "flanker_iti_ms": 400
  },
  {
    "components_fix_3": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_3": [],
    "trial_duration_fix_3": 1700,
    "response_ends_trial_fix_3": false,
    "components_arrow_3": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_incongruent_left.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_3": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796767796746",
        "correct_response": "x"
      }
    ],
    "components_iti_3": [],
    "response_components_iti_3": [],
    "trial_duration_iti_3": 1000,
    "response_ends_trial_iti_3": false,
    "flanker_source_trial": 5,
    "flanker_congruency": "incongruent",
    "flanker_correct_key": "x",
    "flanker_iti_ms": 1000
  },
  {
    "components_fix_3": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_3": [],
    "trial_duration_fix_3": 1700,
    "response_ends_trial_fix_3": false,
    "components_arrow_3": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_congruent_right.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_3": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796767796746",
        "correct_response": "m"
      }
    ],
    "components_iti_3": [],
    "response_components_iti_3": [],
    "trial_duration_iti_3": 600,
    "response_ends_trial_iti_3": false,
    "flanker_source_trial": 6,
    "flanker_congruency": "congruent",
    "flanker_correct_key": "m",
    "flanker_iti_ms": 600
  },
  {
    "components_fix_3": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_3": [],
    "trial_duration_fix_3": 1700,
    "response_ends_trial_fix_3": false,
    "components_arrow_3": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_incongruent_left.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_3": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796767796746",
        "correct_response": "x"
      }
    ],
    "components_iti_3": [],
    "response_components_iti_3": [],
    "trial_duration_iti_3": 1000,
    "response_ends_trial_iti_3": false,
    "flanker_source_trial": 7,
    "flanker_congruency": "incongruent",
    "flanker_correct_key": "x",
    "flanker_iti_ms": 1000
  },
  {
    "components_fix_3": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_3": [],
    "trial_duration_fix_3": 1700,
    "response_ends_trial_fix_3": false,
    "components_arrow_3": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_congruent_right.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_3": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796767796746",
        "correct_response": "m"
      }
    ],
    "components_iti_3": [],
    "response_components_iti_3": [],
    "trial_duration_iti_3": 800,
    "response_ends_trial_iti_3": false,
    "flanker_source_trial": 8,
    "flanker_congruency": "congruent",
    "flanker_correct_key": "m",
    "flanker_iti_ms": 800
  },
  {
    "components_fix_3": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_3": [],
    "trial_duration_fix_3": 1700,
    "response_ends_trial_fix_3": false,
    "components_arrow_3": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_incongruent_left.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_3": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796767796746",
        "correct_response": "x"
      }
    ],
    "components_iti_3": [],
    "response_components_iti_3": [],
    "trial_duration_iti_3": 400,
    "response_ends_trial_iti_3": false,
    "flanker_source_trial": 9,
    "flanker_congruency": "incongruent",
    "flanker_correct_key": "x",
    "flanker_iti_ms": 400
  },
  {
    "components_fix_3": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_3": [],
    "trial_duration_fix_3": 1700,
    "response_ends_trial_fix_3": false,
    "components_arrow_3": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_incongruent_left.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_3": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796767796746",
        "correct_response": "x"
      }
    ],
    "components_iti_3": [],
    "response_components_iti_3": [],
    "trial_duration_iti_3": 800,
    "response_ends_trial_iti_3": false,
    "flanker_source_trial": 10,
    "flanker_congruency": "incongruent",
    "flanker_correct_key": "x",
    "flanker_iti_ms": 800
  },
  {
    "components_fix_3": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_3": [],
    "trial_duration_fix_3": 1700,
    "response_ends_trial_fix_3": false,
    "components_arrow_3": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_congruent_left.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_3": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796767796746",
        "correct_response": "x"
      }
    ],
    "components_iti_3": [],
    "response_components_iti_3": [],
    "trial_duration_iti_3": 600,
    "response_ends_trial_iti_3": false,
    "flanker_source_trial": 11,
    "flanker_congruency": "congruent",
    "flanker_correct_key": "x",
    "flanker_iti_ms": 600
  },
  {
    "components_fix_3": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_3": [],
    "trial_duration_fix_3": 1700,
    "response_ends_trial_fix_3": false,
    "components_arrow_3": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_incongruent_left.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_3": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796767796746",
        "correct_response": "x"
      }
    ],
    "components_iti_3": [],
    "response_components_iti_3": [],
    "trial_duration_iti_3": 800,
    "response_ends_trial_iti_3": false,
    "flanker_source_trial": 12,
    "flanker_congruency": "incongruent",
    "flanker_correct_key": "x",
    "flanker_iti_ms": 800
  },
  {
    "components_fix_3": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_3": [],
    "trial_duration_fix_3": 1700,
    "response_ends_trial_fix_3": false,
    "components_arrow_3": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_incongruent_right.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_3": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796767796746",
        "correct_response": "m"
      }
    ],
    "components_iti_3": [],
    "response_components_iti_3": [],
    "trial_duration_iti_3": 800,
    "response_ends_trial_iti_3": false,
    "flanker_source_trial": 13,
    "flanker_congruency": "incongruent",
    "flanker_correct_key": "m",
    "flanker_iti_ms": 800
  },
  {
    "components_fix_3": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_3": [],
    "trial_duration_fix_3": 1700,
    "response_ends_trial_fix_3": false,
    "components_arrow_3": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_congruent_right.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_3": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796767796746",
        "correct_response": "m"
      }
    ],
    "components_iti_3": [],
    "response_components_iti_3": [],
    "trial_duration_iti_3": 600,
    "response_ends_trial_iti_3": false,
    "flanker_source_trial": 14,
    "flanker_congruency": "congruent",
    "flanker_correct_key": "m",
    "flanker_iti_ms": 600
  },
  {
    "components_fix_3": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_3": [],
    "trial_duration_fix_3": 1700,
    "response_ends_trial_fix_3": false,
    "components_arrow_3": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_congruent_right.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_3": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796767796746",
        "correct_response": "m"
      }
    ],
    "components_iti_3": [],
    "response_components_iti_3": [],
    "trial_duration_iti_3": 400,
    "response_ends_trial_iti_3": false,
    "flanker_source_trial": 15,
    "flanker_congruency": "congruent",
    "flanker_correct_key": "m",
    "flanker_iti_ms": 400
  },
  {
    "components_fix_3": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_3": [],
    "trial_duration_fix_3": 1700,
    "response_ends_trial_fix_3": false,
    "components_arrow_3": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_congruent_left.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_3": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796767796746",
        "correct_response": "x"
      }
    ],
    "components_iti_3": [],
    "response_components_iti_3": [],
    "trial_duration_iti_3": 800,
    "response_ends_trial_iti_3": false,
    "flanker_source_trial": 16,
    "flanker_congruency": "congruent",
    "flanker_correct_key": "x",
    "flanker_iti_ms": 800
  },
  {
    "components_fix_3": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_3": [],
    "trial_duration_fix_3": 1700,
    "response_ends_trial_fix_3": false,
    "components_arrow_3": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_incongruent_right.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_3": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796767796746",
        "correct_response": "m"
      }
    ],
    "components_iti_3": [],
    "response_components_iti_3": [],
    "trial_duration_iti_3": 1000,
    "response_ends_trial_iti_3": false,
    "flanker_source_trial": 17,
    "flanker_congruency": "incongruent",
    "flanker_correct_key": "m",
    "flanker_iti_ms": 1000
  },
  {
    "components_fix_3": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_3": [],
    "trial_duration_fix_3": 1700,
    "response_ends_trial_fix_3": false,
    "components_arrow_3": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_congruent_left.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_3": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796767796746",
        "correct_response": "x"
      }
    ],
    "components_iti_3": [],
    "response_components_iti_3": [],
    "trial_duration_iti_3": 400,
    "response_ends_trial_iti_3": false,
    "flanker_source_trial": 18,
    "flanker_congruency": "congruent",
    "flanker_correct_key": "x",
    "flanker_iti_ms": 400
  },
  {
    "components_fix_3": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_3": [],
    "trial_duration_fix_3": 1700,
    "response_ends_trial_fix_3": false,
    "components_arrow_3": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_incongruent_right.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_3": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796767796746",
        "correct_response": "m"
      }
    ],
    "components_iti_3": [],
    "response_components_iti_3": [],
    "trial_duration_iti_3": 400,
    "response_ends_trial_iti_3": false,
    "flanker_source_trial": 19,
    "flanker_congruency": "incongruent",
    "flanker_correct_key": "m",
    "flanker_iti_ms": 400
  },
  {
    "components_fix_3": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_3": [],
    "trial_duration_fix_3": 1700,
    "response_ends_trial_fix_3": false,
    "components_arrow_3": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_congruent_right.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_3": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796767796746",
        "correct_response": "m"
      }
    ],
    "components_iti_3": [],
    "response_components_iti_3": [],
    "trial_duration_iti_3": 800,
    "response_ends_trial_iti_3": false,
    "flanker_source_trial": 20,
    "flanker_congruency": "congruent",
    "flanker_correct_key": "m",
    "flanker_iti_ms": 800
  },
  {
    "components_fix_3": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_3": [],
    "trial_duration_fix_3": 1700,
    "response_ends_trial_fix_3": false,
    "components_arrow_3": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_congruent_right.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_3": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796767796746",
        "correct_response": "m"
      }
    ],
    "components_iti_3": [],
    "response_components_iti_3": [],
    "trial_duration_iti_3": 1000,
    "response_ends_trial_iti_3": false,
    "flanker_source_trial": 21,
    "flanker_congruency": "congruent",
    "flanker_correct_key": "m",
    "flanker_iti_ms": 1000
  },
  {
    "components_fix_3": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_3": [],
    "trial_duration_fix_3": 1700,
    "response_ends_trial_fix_3": false,
    "components_arrow_3": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_congruent_left.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_3": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796767796746",
        "correct_response": "x"
      }
    ],
    "components_iti_3": [],
    "response_components_iti_3": [],
    "trial_duration_iti_3": 400,
    "response_ends_trial_iti_3": false,
    "flanker_source_trial": 22,
    "flanker_congruency": "congruent",
    "flanker_correct_key": "x",
    "flanker_iti_ms": 400
  },
  {
    "components_fix_3": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_3": [],
    "trial_duration_fix_3": 1700,
    "response_ends_trial_fix_3": false,
    "components_arrow_3": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_congruent_left.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_3": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796767796746",
        "correct_response": "x"
      }
    ],
    "components_iti_3": [],
    "response_components_iti_3": [],
    "trial_duration_iti_3": 1000,
    "response_ends_trial_iti_3": false,
    "flanker_source_trial": 23,
    "flanker_congruency": "congruent",
    "flanker_correct_key": "x",
    "flanker_iti_ms": 1000
  },
  {
    "components_fix_3": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_3": [],
    "trial_duration_fix_3": 1700,
    "response_ends_trial_fix_3": false,
    "components_arrow_3": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_incongruent_right.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_3": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796767796746",
        "correct_response": "m"
      }
    ],
    "components_iti_3": [],
    "response_components_iti_3": [],
    "trial_duration_iti_3": 600,
    "response_ends_trial_iti_3": false,
    "flanker_source_trial": 24,
    "flanker_congruency": "incongruent",
    "flanker_correct_key": "m",
    "flanker_iti_ms": 600
  }
];
    
    
    const fix_3_timeline = {
    type: DynamicPlugin, components: jsPsych.timelineVariable("components_fix_3"),
response_components: jsPsych.timelineVariable("response_components_fix_3"),
trial_duration: jsPsych.timelineVariable("trial_duration_fix_3"),
response_ends_trial: jsPsych.timelineVariable("response_ends_trial_fix_3"),
data: {
    rt: "rt_fix_3",
    trial_id: 1796767166545,
    builder_id: 1796767166545,
    trial_name: "fix_3",
    isInLoop: true,
    branches: [1796767750224],
    branchConditions: [],
    defaultNextTrialId: 1796767750224,
  },
    
    on_start: function(trial) {
      // Then apply custom parameters from branching conditions (higher priority)
      const branchParameters = window.ExpBuilderNavigation?.takeParameters(trial.data?.builder_id ?? trial.data?.trial_id);

      if (branchParameters && typeof branchParameters === 'object') {
        Object.entries(branchParameters).forEach(([key, param]) => {
          if (param && param.source !== 'none') {
            // Parse key to check if it's a nested survey question
            const parts = key.split('::');
            
            if (parts.length === 4) {
              // Format: fieldType::componentName::survey_json::questionName
              const [fieldType, componentName, propName, questionName] = parts;
              
              if (fieldType && componentName && propName === 'survey_json' && questionName) {
                // Find the component by name in the field array
                const fieldArray = trial[fieldType];
                if (Array.isArray(fieldArray)) {
                  const compIndex = fieldArray.findIndex(c => c.name === componentName);
                  if (compIndex !== -1 && fieldArray[compIndex].survey_json) {
                    // Survey questions can live in a root "elements" array or
                    // inside "pages"; survey-core ignores page questions when
                    // both exist.
                    const findSurveyQuestion = (surveyJson, questionName) => {
                      if (!surveyJson) return undefined;
                      const lists = [];
                      if (Array.isArray(surveyJson.pages)) {
                        for (const page of surveyJson.pages) {
                          if (Array.isArray(page && page.elements)) lists.push(page.elements);
                        }
                      }
                      if (Array.isArray(surveyJson.elements)) lists.push(surveyJson.elements);
                      for (const list of lists) {
                        const found = list.find((item) => item && item.name === questionName);
                        if (found) return found;
                      }
                      return undefined;
                    };
                    const question = findSurveyQuestion(fieldArray[compIndex].survey_json, questionName);
                    
                    if (question) {
                      // Apply the override value (from typed or csv)
                      let valueToSet;
                      if (param.source === 'typed') {
                        valueToSet = String(param.value); // Convert to string for SurveyJS
                      } else if (param.source === 'csv') {
                        valueToSet = String(trial[param.value]); // Get from CSV column and convert to string
                      }
                      
                      if (valueToSet !== undefined && valueToSet !== null) {
                        question.defaultValue = valueToSet;
                      }
                    }
                  }
                }
              }
            } else if (parts.length === 3) {
              // Format: fieldType::componentName::property (for DynamicPlugin components)
              const [fieldType, componentName, propName] = parts;
              
              if (fieldType && componentName && propName) {
                // Find the component by name in the field array
                const fieldArray = trial[fieldType];
                if (Array.isArray(fieldArray)) {
                  const compIndex = fieldArray.findIndex(c => c.name === componentName);
                  if (compIndex !== -1) {
                    // Apply the override value (from typed or csv)
                    let valueToSet;
                    if (param.source === 'typed') {
                      valueToSet = param.value;
                    } else if (param.source === 'csv') {
                      valueToSet = trial[param.value];
                    }
                    
                    if (valueToSet !== undefined && valueToSet !== null) {
                      fieldArray[compIndex][propName] = valueToSet;
                    }
                  }
                }
              }
            } else {
              // Normal parameter (not nested survey question)
              if (param.source === 'typed' && param.value !== undefined && param.value !== null) {
                trial[key] = param.value;
              } else if (param.source === 'csv' && param.value !== undefined && param.value !== null) {
                trial[key] = trial[param.value];
              }
            }
          }
        });
      }
      
    },
    
    on_finish: function(data) {
    
    
      const branchDecision = window.ExpBuilderBranching.decide(
        data, [1796767750224], [], 1796767750224
      );
      window.ExpBuilderNavigation?.requestBranch(data, branchDecision);
  
  },};
window.ExpBuilderNavigation?.registerTrial(1796767166545, fix_3_timeline);



    
    const arrow_3_timeline = {
    type: DynamicPlugin, components: jsPsych.timelineVariable("components_arrow_3"),
response_components: jsPsych.timelineVariable("response_components_arrow_3"),

data: {
    rt: "rt_arrow_3",
    trial_id: 1796767750224,
    builder_id: 1796767750224,
    trial_name: "arrow_3",
    source_trial: jsPsych.timelineVariable("flanker_source_trial"),
    planned_iti_ms: jsPsych.timelineVariable("flanker_iti_ms"),
    isInLoop: true,
    branches: [1796767819535],
    branchConditions: [],
    defaultNextTrialId: 1796767819535,
  },
    
    on_start: function(trial) {
      // Then apply custom parameters from branching conditions (higher priority)
      const branchParameters = window.ExpBuilderNavigation?.takeParameters(trial.data?.builder_id ?? trial.data?.trial_id);

      if (branchParameters && typeof branchParameters === 'object') {
        Object.entries(branchParameters).forEach(([key, param]) => {
          if (param && param.source !== 'none') {
            // Parse key to check if it's a nested survey question
            const parts = key.split('::');
            
            if (parts.length === 4) {
              // Format: fieldType::componentName::survey_json::questionName
              const [fieldType, componentName, propName, questionName] = parts;
              
              if (fieldType && componentName && propName === 'survey_json' && questionName) {
                // Find the component by name in the field array
                const fieldArray = trial[fieldType];
                if (Array.isArray(fieldArray)) {
                  const compIndex = fieldArray.findIndex(c => c.name === componentName);
                  if (compIndex !== -1 && fieldArray[compIndex].survey_json) {
                    // Survey questions can live in a root "elements" array or
                    // inside "pages"; survey-core ignores page questions when
                    // both exist.
                    const findSurveyQuestion = (surveyJson, questionName) => {
                      if (!surveyJson) return undefined;
                      const lists = [];
                      if (Array.isArray(surveyJson.pages)) {
                        for (const page of surveyJson.pages) {
                          if (Array.isArray(page && page.elements)) lists.push(page.elements);
                        }
                      }
                      if (Array.isArray(surveyJson.elements)) lists.push(surveyJson.elements);
                      for (const list of lists) {
                        const found = list.find((item) => item && item.name === questionName);
                        if (found) return found;
                      }
                      return undefined;
                    };
                    const question = findSurveyQuestion(fieldArray[compIndex].survey_json, questionName);
                    
                    if (question) {
                      // Apply the override value (from typed or csv)
                      let valueToSet;
                      if (param.source === 'typed') {
                        valueToSet = String(param.value); // Convert to string for SurveyJS
                      } else if (param.source === 'csv') {
                        valueToSet = String(trial[param.value]); // Get from CSV column and convert to string
                      }
                      
                      if (valueToSet !== undefined && valueToSet !== null) {
                        question.defaultValue = valueToSet;
                      }
                    }
                  }
                }
              }
            } else if (parts.length === 3) {
              // Format: fieldType::componentName::property (for DynamicPlugin components)
              const [fieldType, componentName, propName] = parts;
              
              if (fieldType && componentName && propName) {
                // Find the component by name in the field array
                const fieldArray = trial[fieldType];
                if (Array.isArray(fieldArray)) {
                  const compIndex = fieldArray.findIndex(c => c.name === componentName);
                  if (compIndex !== -1) {
                    // Apply the override value (from typed or csv)
                    let valueToSet;
                    if (param.source === 'typed') {
                      valueToSet = param.value;
                    } else if (param.source === 'csv') {
                      valueToSet = trial[param.value];
                    }
                    
                    if (valueToSet !== undefined && valueToSet !== null) {
                      fieldArray[compIndex][propName] = valueToSet;
                    }
                  }
                }
              }
            } else {
              // Normal parameter (not nested survey question)
              if (param.source === 'typed' && param.value !== undefined && param.value !== null) {
                trial[key] = param.value;
              } else if (param.source === 'csv' && param.value !== undefined && param.value !== null) {
                trial[key] = trial[param.value];
              }
            }
          }
        });
      }
      
    },
    
    on_finish: function(data) {
      flankerScore(data, 3);
    
    
      const branchDecision = window.ExpBuilderBranching.decide(
        data, [1796767819535], [], 1796767819535
      );
      window.ExpBuilderNavigation?.requestBranch(data, branchDecision);
  
  },};
window.ExpBuilderNavigation?.registerTrial(1796767750224, arrow_3_timeline);



    
    const iti_3_timeline = {
    type: DynamicPlugin, components: jsPsych.timelineVariable("components_iti_3"),
response_components: jsPsych.timelineVariable("response_components_iti_3"),
trial_duration: jsPsych.timelineVariable("trial_duration_iti_3"),
response_ends_trial: jsPsych.timelineVariable("response_ends_trial_iti_3"),
data: {
    rt: "rt_iti_3",
    trial_id: 1796767819535,
    builder_id: 1796767819535,
    trial_name: "iti_3",
    isInLoop: true,
    branches: [1796767918690],
    branchConditions: [],
    defaultNextTrialId: 1796767918690,
  },
    
    on_start: function(trial) {
      // Then apply custom parameters from branching conditions (higher priority)
      const branchParameters = window.ExpBuilderNavigation?.takeParameters(trial.data?.builder_id ?? trial.data?.trial_id);

      if (branchParameters && typeof branchParameters === 'object') {
        Object.entries(branchParameters).forEach(([key, param]) => {
          if (param && param.source !== 'none') {
            // Parse key to check if it's a nested survey question
            const parts = key.split('::');
            
            if (parts.length === 4) {
              // Format: fieldType::componentName::survey_json::questionName
              const [fieldType, componentName, propName, questionName] = parts;
              
              if (fieldType && componentName && propName === 'survey_json' && questionName) {
                // Find the component by name in the field array
                const fieldArray = trial[fieldType];
                if (Array.isArray(fieldArray)) {
                  const compIndex = fieldArray.findIndex(c => c.name === componentName);
                  if (compIndex !== -1 && fieldArray[compIndex].survey_json) {
                    // Survey questions can live in a root "elements" array or
                    // inside "pages"; survey-core ignores page questions when
                    // both exist.
                    const findSurveyQuestion = (surveyJson, questionName) => {
                      if (!surveyJson) return undefined;
                      const lists = [];
                      if (Array.isArray(surveyJson.pages)) {
                        for (const page of surveyJson.pages) {
                          if (Array.isArray(page && page.elements)) lists.push(page.elements);
                        }
                      }
                      if (Array.isArray(surveyJson.elements)) lists.push(surveyJson.elements);
                      for (const list of lists) {
                        const found = list.find((item) => item && item.name === questionName);
                        if (found) return found;
                      }
                      return undefined;
                    };
                    const question = findSurveyQuestion(fieldArray[compIndex].survey_json, questionName);
                    
                    if (question) {
                      // Apply the override value (from typed or csv)
                      let valueToSet;
                      if (param.source === 'typed') {
                        valueToSet = String(param.value); // Convert to string for SurveyJS
                      } else if (param.source === 'csv') {
                        valueToSet = String(trial[param.value]); // Get from CSV column and convert to string
                      }
                      
                      if (valueToSet !== undefined && valueToSet !== null) {
                        question.defaultValue = valueToSet;
                      }
                    }
                  }
                }
              }
            } else if (parts.length === 3) {
              // Format: fieldType::componentName::property (for DynamicPlugin components)
              const [fieldType, componentName, propName] = parts;
              
              if (fieldType && componentName && propName) {
                // Find the component by name in the field array
                const fieldArray = trial[fieldType];
                if (Array.isArray(fieldArray)) {
                  const compIndex = fieldArray.findIndex(c => c.name === componentName);
                  if (compIndex !== -1) {
                    // Apply the override value (from typed or csv)
                    let valueToSet;
                    if (param.source === 'typed') {
                      valueToSet = param.value;
                    } else if (param.source === 'csv') {
                      valueToSet = trial[param.value];
                    }
                    
                    if (valueToSet !== undefined && valueToSet !== null) {
                      fieldArray[compIndex][propName] = valueToSet;
                    }
                  }
                }
              }
            } else {
              // Normal parameter (not nested survey question)
              if (param.source === 'typed' && param.value !== undefined && param.value !== null) {
                trial[key] = param.value;
              } else if (param.source === 'csv' && param.value !== undefined && param.value !== null) {
                trial[key] = trial[param.value];
              }
            }
          }
        });
      }
      
    },
    
    on_finish: function(data) {
    
    
      const branchDecision = window.ExpBuilderBranching.decide(
        data, [1796767918690], [], 1796767918690
      );
      window.ExpBuilderNavigation?.requestBranch(data, branchDecision);
  
  },};
window.ExpBuilderNavigation?.registerTrial(1796767819535, iti_3_timeline);

    const loop_1796767177318_procedure = {
      timeline: [fix_3_timeline, arrow_3_timeline, iti_3_timeline],
      timeline_variables: test_stimuli_loop_1796767177318.length ? test_stimuli_loop_1796767177318 : [{}],
      get repetitions() {
    return window.ExpBuilderNavigation?.remainingLoopRepetitions("loop_1796767177318", 1) ?? 1;
  },
  randomize_order: false,
  sample: { type: 'custom', fn: function(indices) {
    if (window.ExpBuilderNavigation) {
      return window.ExpBuilderNavigation.sampleLoop("loop_1796767177318", indices, true, false);
    }
    return jsPsych.randomization.shuffle(indices);
  } },
      

  data: {
    loop_id: "loop_1796767177318"
  },
};
window.ExpBuilderNavigation?.registerLoop("loop_1796767177318", loop_1796767177318_procedure, {"entryItemId":1796767166545,"nextItemId":null});
timeline.push(loop_1796767177318_procedure);



const test_stimuli_descanso_3 = [{components: [{ type: "TextComponent", coordinates: {"x":0,"y":0}, zIndex: 1, text: "Descanso", font_color: "#000000", font_family: "sans-serif", font_weight: "bold", font_style: "normal", text_align: "center", line_height: 1.5, background_color: "transparent", padding: "0px", border_radius: 0, border_color: "transparent", border_width: 0, name: "TextComponent_1", _font_size_runtime_vw: 3.90625 }],
response_components: [{ type: "ButtonResponseComponent", coordinates: {"x":0,"y":-50}, width: 7.96626101644, height: 3.39737602172, zIndex: 2, choices: ["Continuar"], button_color: "#ffffff", button_text_color: "#000000", button_border_radius: 10, button_border_color: "#000000", button_border_width: 1, button_padding: "6px 14px", name: "ButtonResponseComponent_1", _button_font_size_runtime_vw: 1.5625, component_id: "ButtonResponseComponent-1796767949251" }]}];
    const descanso_3_timeline = {
    type: DynamicPlugin, components: jsPsych.timelineVariable("components"),
response_components: jsPsych.timelineVariable("response_components"),

data: {
    rt: "rt",
    trial_id: 1796767918690,
    builder_id: 1796767918690,
    trial_name: "descanso_3",
    
    branches: [1796768030279],
    branchConditions: [],
    defaultNextTrialId: 1796768030279,
  },
    
    on_start: function(trial) {
      // Then apply custom parameters from branching conditions (higher priority)
      const branchParameters = window.ExpBuilderNavigation?.takeParameters(trial.data?.builder_id ?? trial.data?.trial_id);

      if (branchParameters && typeof branchParameters === 'object') {
        Object.entries(branchParameters).forEach(([key, param]) => {
          if (param && param.source !== 'none') {
            // Parse key to check if it's a nested survey question
            const parts = key.split('::');
            
            if (parts.length === 4) {
              // Format: fieldType::componentName::survey_json::questionName
              const [fieldType, componentName, propName, questionName] = parts;
              
              if (fieldType && componentName && propName === 'survey_json' && questionName) {
                // Find the component by name in the field array
                const fieldArray = trial[fieldType];
                if (Array.isArray(fieldArray)) {
                  const compIndex = fieldArray.findIndex(c => c.name === componentName);
                  if (compIndex !== -1 && fieldArray[compIndex].survey_json) {
                    // Survey questions can live in a root "elements" array or
                    // inside "pages"; survey-core ignores page questions when
                    // both exist.
                    const findSurveyQuestion = (surveyJson, questionName) => {
                      if (!surveyJson) return undefined;
                      const lists = [];
                      if (Array.isArray(surveyJson.pages)) {
                        for (const page of surveyJson.pages) {
                          if (Array.isArray(page && page.elements)) lists.push(page.elements);
                        }
                      }
                      if (Array.isArray(surveyJson.elements)) lists.push(surveyJson.elements);
                      for (const list of lists) {
                        const found = list.find((item) => item && item.name === questionName);
                        if (found) return found;
                      }
                      return undefined;
                    };
                    const question = findSurveyQuestion(fieldArray[compIndex].survey_json, questionName);
                    
                    if (question) {
                      // Apply the override value (from typed or csv)
                      let valueToSet;
                      if (param.source === 'typed') {
                        valueToSet = String(param.value); // Convert to string for SurveyJS
                      } else if (param.source === 'csv') {
                        valueToSet = String(trial[param.value]); // Get from CSV column and convert to string
                      }
                      
                      if (valueToSet !== undefined && valueToSet !== null) {
                        question.defaultValue = valueToSet;
                      }
                    }
                  }
                }
              }
            } else if (parts.length === 3) {
              // Format: fieldType::componentName::property (for DynamicPlugin components)
              const [fieldType, componentName, propName] = parts;
              
              if (fieldType && componentName && propName) {
                // Find the component by name in the field array
                const fieldArray = trial[fieldType];
                if (Array.isArray(fieldArray)) {
                  const compIndex = fieldArray.findIndex(c => c.name === componentName);
                  if (compIndex !== -1) {
                    // Apply the override value (from typed or csv)
                    let valueToSet;
                    if (param.source === 'typed') {
                      valueToSet = param.value;
                    } else if (param.source === 'csv') {
                      valueToSet = trial[param.value];
                    }
                    
                    if (valueToSet !== undefined && valueToSet !== null) {
                      fieldArray[compIndex][propName] = valueToSet;
                    }
                  }
                }
              }
            } else {
              // Normal parameter (not nested survey question)
              if (param.source === 'typed' && param.value !== undefined && param.value !== null) {
                trial[key] = param.value;
              } else if (param.source === 'csv' && param.value !== undefined && param.value !== null) {
                trial[key] = trial[param.value];
              }
            }
          }
        });
      }
      
    },
    
    on_finish: function(data) {
    
    
      const branchDecision = window.ExpBuilderBranching.decide(
        data, [1796768030279], [], 1796768030279
      );
      window.ExpBuilderNavigation?.requestBranch(data, branchDecision);
  
  },};
    const descanso_3_procedure = {
    timeline: 
    [descanso_3_timeline],
    timeline_variables: test_stimuli_descanso_3,
    };
    timeline.push(descanso_3_procedure);
  
window.ExpBuilderNavigation?.registerTrial(1796767918690, descanso_3_procedure);



    const test_stimuli_loop_1796771280563 = [
  {
    "components_fix_4": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_4": [],
    "trial_duration_fix_4": 1700,
    "components_arrow_4": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_incongruent_left.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_4": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796771377424",
        "correct_response": "x"
      }
    ],
    "components_iti_4": [],
    "response_components_iti_4": [],
    "trial_duration_iti_4": 600,
    "response_ends_trial_iti_4": false,
    "flanker_source_trial": 1,
    "flanker_congruency": "incongruent",
    "flanker_correct_key": "x",
    "flanker_iti_ms": 600
  },
  {
    "components_fix_4": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_4": [],
    "trial_duration_fix_4": 1700,
    "components_arrow_4": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_congruent_left.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_4": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796771377424",
        "correct_response": "x"
      }
    ],
    "components_iti_4": [],
    "response_components_iti_4": [],
    "trial_duration_iti_4": 600,
    "response_ends_trial_iti_4": false,
    "flanker_source_trial": 2,
    "flanker_congruency": "congruent",
    "flanker_correct_key": "x",
    "flanker_iti_ms": 600
  },
  {
    "components_fix_4": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_4": [],
    "trial_duration_fix_4": 1700,
    "components_arrow_4": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_incongruent_right.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_4": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796771377424",
        "correct_response": "m"
      }
    ],
    "components_iti_4": [],
    "response_components_iti_4": [],
    "trial_duration_iti_4": 1000,
    "response_ends_trial_iti_4": false,
    "flanker_source_trial": 3,
    "flanker_congruency": "incongruent",
    "flanker_correct_key": "m",
    "flanker_iti_ms": 1000
  },
  {
    "components_fix_4": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_4": [],
    "trial_duration_fix_4": 1700,
    "components_arrow_4": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_incongruent_right.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_4": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796771377424",
        "correct_response": "m"
      }
    ],
    "components_iti_4": [],
    "response_components_iti_4": [],
    "trial_duration_iti_4": 400,
    "response_ends_trial_iti_4": false,
    "flanker_source_trial": 4,
    "flanker_congruency": "incongruent",
    "flanker_correct_key": "m",
    "flanker_iti_ms": 400
  },
  {
    "components_fix_4": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_4": [],
    "trial_duration_fix_4": 1700,
    "components_arrow_4": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_incongruent_left.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_4": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796771377424",
        "correct_response": "x"
      }
    ],
    "components_iti_4": [],
    "response_components_iti_4": [],
    "trial_duration_iti_4": 1000,
    "response_ends_trial_iti_4": false,
    "flanker_source_trial": 5,
    "flanker_congruency": "incongruent",
    "flanker_correct_key": "x",
    "flanker_iti_ms": 1000
  },
  {
    "components_fix_4": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_4": [],
    "trial_duration_fix_4": 1700,
    "components_arrow_4": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_congruent_right.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_4": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796771377424",
        "correct_response": "m"
      }
    ],
    "components_iti_4": [],
    "response_components_iti_4": [],
    "trial_duration_iti_4": 600,
    "response_ends_trial_iti_4": false,
    "flanker_source_trial": 6,
    "flanker_congruency": "congruent",
    "flanker_correct_key": "m",
    "flanker_iti_ms": 600
  },
  {
    "components_fix_4": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_4": [],
    "trial_duration_fix_4": 1700,
    "components_arrow_4": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_incongruent_left.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_4": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796771377424",
        "correct_response": "x"
      }
    ],
    "components_iti_4": [],
    "response_components_iti_4": [],
    "trial_duration_iti_4": 1000,
    "response_ends_trial_iti_4": false,
    "flanker_source_trial": 7,
    "flanker_congruency": "incongruent",
    "flanker_correct_key": "x",
    "flanker_iti_ms": 1000
  },
  {
    "components_fix_4": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_4": [],
    "trial_duration_fix_4": 1700,
    "components_arrow_4": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_congruent_right.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_4": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796771377424",
        "correct_response": "m"
      }
    ],
    "components_iti_4": [],
    "response_components_iti_4": [],
    "trial_duration_iti_4": 800,
    "response_ends_trial_iti_4": false,
    "flanker_source_trial": 8,
    "flanker_congruency": "congruent",
    "flanker_correct_key": "m",
    "flanker_iti_ms": 800
  },
  {
    "components_fix_4": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_4": [],
    "trial_duration_fix_4": 1700,
    "components_arrow_4": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_incongruent_left.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_4": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796771377424",
        "correct_response": "x"
      }
    ],
    "components_iti_4": [],
    "response_components_iti_4": [],
    "trial_duration_iti_4": 400,
    "response_ends_trial_iti_4": false,
    "flanker_source_trial": 9,
    "flanker_congruency": "incongruent",
    "flanker_correct_key": "x",
    "flanker_iti_ms": 400
  },
  {
    "components_fix_4": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_4": [],
    "trial_duration_fix_4": 1700,
    "components_arrow_4": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_incongruent_left.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_4": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796771377424",
        "correct_response": "x"
      }
    ],
    "components_iti_4": [],
    "response_components_iti_4": [],
    "trial_duration_iti_4": 800,
    "response_ends_trial_iti_4": false,
    "flanker_source_trial": 10,
    "flanker_congruency": "incongruent",
    "flanker_correct_key": "x",
    "flanker_iti_ms": 800
  },
  {
    "components_fix_4": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_4": [],
    "trial_duration_fix_4": 1700,
    "components_arrow_4": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_congruent_left.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_4": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796771377424",
        "correct_response": "x"
      }
    ],
    "components_iti_4": [],
    "response_components_iti_4": [],
    "trial_duration_iti_4": 600,
    "response_ends_trial_iti_4": false,
    "flanker_source_trial": 11,
    "flanker_congruency": "congruent",
    "flanker_correct_key": "x",
    "flanker_iti_ms": 600
  },
  {
    "components_fix_4": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_4": [],
    "trial_duration_fix_4": 1700,
    "components_arrow_4": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_incongruent_left.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_4": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796771377424",
        "correct_response": "x"
      }
    ],
    "components_iti_4": [],
    "response_components_iti_4": [],
    "trial_duration_iti_4": 800,
    "response_ends_trial_iti_4": false,
    "flanker_source_trial": 12,
    "flanker_congruency": "incongruent",
    "flanker_correct_key": "x",
    "flanker_iti_ms": 800
  },
  {
    "components_fix_4": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_4": [],
    "trial_duration_fix_4": 1700,
    "components_arrow_4": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_incongruent_right.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_4": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796771377424",
        "correct_response": "m"
      }
    ],
    "components_iti_4": [],
    "response_components_iti_4": [],
    "trial_duration_iti_4": 800,
    "response_ends_trial_iti_4": false,
    "flanker_source_trial": 13,
    "flanker_congruency": "incongruent",
    "flanker_correct_key": "m",
    "flanker_iti_ms": 800
  },
  {
    "components_fix_4": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_4": [],
    "trial_duration_fix_4": 1700,
    "components_arrow_4": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_congruent_right.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_4": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796771377424",
        "correct_response": "m"
      }
    ],
    "components_iti_4": [],
    "response_components_iti_4": [],
    "trial_duration_iti_4": 600,
    "response_ends_trial_iti_4": false,
    "flanker_source_trial": 14,
    "flanker_congruency": "congruent",
    "flanker_correct_key": "m",
    "flanker_iti_ms": 600
  },
  {
    "components_fix_4": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_4": [],
    "trial_duration_fix_4": 1700,
    "components_arrow_4": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_congruent_right.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_4": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796771377424",
        "correct_response": "m"
      }
    ],
    "components_iti_4": [],
    "response_components_iti_4": [],
    "trial_duration_iti_4": 400,
    "response_ends_trial_iti_4": false,
    "flanker_source_trial": 15,
    "flanker_congruency": "congruent",
    "flanker_correct_key": "m",
    "flanker_iti_ms": 400
  },
  {
    "components_fix_4": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_4": [],
    "trial_duration_fix_4": 1700,
    "components_arrow_4": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_congruent_left.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_4": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796771377424",
        "correct_response": "x"
      }
    ],
    "components_iti_4": [],
    "response_components_iti_4": [],
    "trial_duration_iti_4": 800,
    "response_ends_trial_iti_4": false,
    "flanker_source_trial": 16,
    "flanker_congruency": "congruent",
    "flanker_correct_key": "x",
    "flanker_iti_ms": 800
  },
  {
    "components_fix_4": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_4": [],
    "trial_duration_fix_4": 1700,
    "components_arrow_4": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_incongruent_right.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_4": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796771377424",
        "correct_response": "m"
      }
    ],
    "components_iti_4": [],
    "response_components_iti_4": [],
    "trial_duration_iti_4": 1000,
    "response_ends_trial_iti_4": false,
    "flanker_source_trial": 17,
    "flanker_congruency": "incongruent",
    "flanker_correct_key": "m",
    "flanker_iti_ms": 1000
  },
  {
    "components_fix_4": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_4": [],
    "trial_duration_fix_4": 1700,
    "components_arrow_4": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_congruent_left.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_4": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796771377424",
        "correct_response": "x"
      }
    ],
    "components_iti_4": [],
    "response_components_iti_4": [],
    "trial_duration_iti_4": 400,
    "response_ends_trial_iti_4": false,
    "flanker_source_trial": 18,
    "flanker_congruency": "congruent",
    "flanker_correct_key": "x",
    "flanker_iti_ms": 400
  },
  {
    "components_fix_4": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_4": [],
    "trial_duration_fix_4": 1700,
    "components_arrow_4": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_incongruent_right.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_4": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796771377424",
        "correct_response": "m"
      }
    ],
    "components_iti_4": [],
    "response_components_iti_4": [],
    "trial_duration_iti_4": 400,
    "response_ends_trial_iti_4": false,
    "flanker_source_trial": 19,
    "flanker_congruency": "incongruent",
    "flanker_correct_key": "m",
    "flanker_iti_ms": 400
  },
  {
    "components_fix_4": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_4": [],
    "trial_duration_fix_4": 1700,
    "components_arrow_4": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_congruent_right.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_4": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796771377424",
        "correct_response": "m"
      }
    ],
    "components_iti_4": [],
    "response_components_iti_4": [],
    "trial_duration_iti_4": 800,
    "response_ends_trial_iti_4": false,
    "flanker_source_trial": 20,
    "flanker_congruency": "congruent",
    "flanker_correct_key": "m",
    "flanker_iti_ms": 800
  },
  {
    "components_fix_4": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_4": [],
    "trial_duration_fix_4": 1700,
    "components_arrow_4": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_congruent_right.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_4": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796771377424",
        "correct_response": "m"
      }
    ],
    "components_iti_4": [],
    "response_components_iti_4": [],
    "trial_duration_iti_4": 1000,
    "response_ends_trial_iti_4": false,
    "flanker_source_trial": 21,
    "flanker_congruency": "congruent",
    "flanker_correct_key": "m",
    "flanker_iti_ms": 1000
  },
  {
    "components_fix_4": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_4": [],
    "trial_duration_fix_4": 1700,
    "components_arrow_4": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_congruent_left.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_4": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796771377424",
        "correct_response": "x"
      }
    ],
    "components_iti_4": [],
    "response_components_iti_4": [],
    "trial_duration_iti_4": 400,
    "response_ends_trial_iti_4": false,
    "flanker_source_trial": 22,
    "flanker_congruency": "congruent",
    "flanker_correct_key": "x",
    "flanker_iti_ms": 400
  },
  {
    "components_fix_4": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_4": [],
    "trial_duration_fix_4": 1700,
    "components_arrow_4": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_congruent_left.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_4": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796771377424",
        "correct_response": "x"
      }
    ],
    "components_iti_4": [],
    "response_components_iti_4": [],
    "trial_duration_iti_4": 1000,
    "response_ends_trial_iti_4": false,
    "flanker_source_trial": 23,
    "flanker_congruency": "congruent",
    "flanker_correct_key": "x",
    "flanker_iti_ms": 1000
  },
  {
    "components_fix_4": [
      {
        "type": "TextComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "text": "+",
        "font_color": "#000000",
        "font_family": "sans-serif",
        "font_weight": "bold",
        "font_style": "normal",
        "text_align": "center",
        "line_height": 1.5,
        "background_color": "transparent",
        "padding": "0px",
        "border_radius": 0,
        "border_color": "transparent",
        "border_width": 0,
        "name": "TextComponent_1",
        "_font_size_runtime_vw": 3.90625
      }
    ],
    "response_components_fix_4": [],
    "trial_duration_fix_4": 1700,
    "components_arrow_4": [
      {
        "type": "ImageComponent",
        "coordinates": {
          "x": 0,
          "y": 0
        },
        "zIndex": 1,
        "stimulus": "img/flanker_incongruent_right.png",
        "name": "ImageComponent_1"
      }
    ],
    "response_components_arrow_4": [
      {
        "type": "KeyboardResponseComponent",
        "coordinates": {
          "x": 0,
          "y": -50
        },
        "width": 7.8125,
        "height": 1.953125,
        "zIndex": 2,
        "choices": [
          "x",
          "m"
        ],
        "name": "KeyboardResponseComponent_1",
        "component_id": "KeyboardResponseComponent-1796771377424",
        "correct_response": "m"
      }
    ],
    "components_iti_4": [],
    "response_components_iti_4": [],
    "trial_duration_iti_4": 600,
    "response_ends_trial_iti_4": false,
    "flanker_source_trial": 24,
    "flanker_congruency": "incongruent",
    "flanker_correct_key": "m",
    "flanker_iti_ms": 600
  }
];
    
    
    const fix_4_timeline = {
    type: DynamicPlugin, components: jsPsych.timelineVariable("components_fix_4"),
response_components: jsPsych.timelineVariable("response_components_fix_4"),
trial_duration: jsPsych.timelineVariable("trial_duration_fix_4"),
data: {
    rt: "rt_fix_4",
    trial_id: 1796768030279,
    builder_id: 1796768030279,
    trial_name: "fix_4",
    isInLoop: true,
    branches: [1796771349449],
    branchConditions: [],
    defaultNextTrialId: 1796771349449,
  },
    
    on_start: function(trial) {
      // Then apply custom parameters from branching conditions (higher priority)
      const branchParameters = window.ExpBuilderNavigation?.takeParameters(trial.data?.builder_id ?? trial.data?.trial_id);

      if (branchParameters && typeof branchParameters === 'object') {
        Object.entries(branchParameters).forEach(([key, param]) => {
          if (param && param.source !== 'none') {
            // Parse key to check if it's a nested survey question
            const parts = key.split('::');
            
            if (parts.length === 4) {
              // Format: fieldType::componentName::survey_json::questionName
              const [fieldType, componentName, propName, questionName] = parts;
              
              if (fieldType && componentName && propName === 'survey_json' && questionName) {
                // Find the component by name in the field array
                const fieldArray = trial[fieldType];
                if (Array.isArray(fieldArray)) {
                  const compIndex = fieldArray.findIndex(c => c.name === componentName);
                  if (compIndex !== -1 && fieldArray[compIndex].survey_json) {
                    // Survey questions can live in a root "elements" array or
                    // inside "pages"; survey-core ignores page questions when
                    // both exist.
                    const findSurveyQuestion = (surveyJson, questionName) => {
                      if (!surveyJson) return undefined;
                      const lists = [];
                      if (Array.isArray(surveyJson.pages)) {
                        for (const page of surveyJson.pages) {
                          if (Array.isArray(page && page.elements)) lists.push(page.elements);
                        }
                      }
                      if (Array.isArray(surveyJson.elements)) lists.push(surveyJson.elements);
                      for (const list of lists) {
                        const found = list.find((item) => item && item.name === questionName);
                        if (found) return found;
                      }
                      return undefined;
                    };
                    const question = findSurveyQuestion(fieldArray[compIndex].survey_json, questionName);
                    
                    if (question) {
                      // Apply the override value (from typed or csv)
                      let valueToSet;
                      if (param.source === 'typed') {
                        valueToSet = String(param.value); // Convert to string for SurveyJS
                      } else if (param.source === 'csv') {
                        valueToSet = String(trial[param.value]); // Get from CSV column and convert to string
                      }
                      
                      if (valueToSet !== undefined && valueToSet !== null) {
                        question.defaultValue = valueToSet;
                      }
                    }
                  }
                }
              }
            } else if (parts.length === 3) {
              // Format: fieldType::componentName::property (for DynamicPlugin components)
              const [fieldType, componentName, propName] = parts;
              
              if (fieldType && componentName && propName) {
                // Find the component by name in the field array
                const fieldArray = trial[fieldType];
                if (Array.isArray(fieldArray)) {
                  const compIndex = fieldArray.findIndex(c => c.name === componentName);
                  if (compIndex !== -1) {
                    // Apply the override value (from typed or csv)
                    let valueToSet;
                    if (param.source === 'typed') {
                      valueToSet = param.value;
                    } else if (param.source === 'csv') {
                      valueToSet = trial[param.value];
                    }
                    
                    if (valueToSet !== undefined && valueToSet !== null) {
                      fieldArray[compIndex][propName] = valueToSet;
                    }
                  }
                }
              }
            } else {
              // Normal parameter (not nested survey question)
              if (param.source === 'typed' && param.value !== undefined && param.value !== null) {
                trial[key] = param.value;
              } else if (param.source === 'csv' && param.value !== undefined && param.value !== null) {
                trial[key] = trial[param.value];
              }
            }
          }
        });
      }
      
    },
    
    on_finish: function(data) {
    
    
      const branchDecision = window.ExpBuilderBranching.decide(
        data, [1796771349449], [], 1796771349449
      );
      window.ExpBuilderNavigation?.requestBranch(data, branchDecision);
  
  },};
window.ExpBuilderNavigation?.registerTrial(1796768030279, fix_4_timeline);



    
    const arrow_4_timeline = {
    type: DynamicPlugin, components: jsPsych.timelineVariable("components_arrow_4"),
response_components: jsPsych.timelineVariable("response_components_arrow_4"),

data: {
    rt: "rt_arrow_4",
    trial_id: 1796771349449,
    builder_id: 1796771349449,
    trial_name: "arrow_4",
    source_trial: jsPsych.timelineVariable("flanker_source_trial"),
    planned_iti_ms: jsPsych.timelineVariable("flanker_iti_ms"),
    isInLoop: true,
    branches: [1796771390832],
    branchConditions: [],
    defaultNextTrialId: 1796771390832,
  },
    
    on_start: function(trial) {
      // Then apply custom parameters from branching conditions (higher priority)
      const branchParameters = window.ExpBuilderNavigation?.takeParameters(trial.data?.builder_id ?? trial.data?.trial_id);

      if (branchParameters && typeof branchParameters === 'object') {
        Object.entries(branchParameters).forEach(([key, param]) => {
          if (param && param.source !== 'none') {
            // Parse key to check if it's a nested survey question
            const parts = key.split('::');
            
            if (parts.length === 4) {
              // Format: fieldType::componentName::survey_json::questionName
              const [fieldType, componentName, propName, questionName] = parts;
              
              if (fieldType && componentName && propName === 'survey_json' && questionName) {
                // Find the component by name in the field array
                const fieldArray = trial[fieldType];
                if (Array.isArray(fieldArray)) {
                  const compIndex = fieldArray.findIndex(c => c.name === componentName);
                  if (compIndex !== -1 && fieldArray[compIndex].survey_json) {
                    // Survey questions can live in a root "elements" array or
                    // inside "pages"; survey-core ignores page questions when
                    // both exist.
                    const findSurveyQuestion = (surveyJson, questionName) => {
                      if (!surveyJson) return undefined;
                      const lists = [];
                      if (Array.isArray(surveyJson.pages)) {
                        for (const page of surveyJson.pages) {
                          if (Array.isArray(page && page.elements)) lists.push(page.elements);
                        }
                      }
                      if (Array.isArray(surveyJson.elements)) lists.push(surveyJson.elements);
                      for (const list of lists) {
                        const found = list.find((item) => item && item.name === questionName);
                        if (found) return found;
                      }
                      return undefined;
                    };
                    const question = findSurveyQuestion(fieldArray[compIndex].survey_json, questionName);
                    
                    if (question) {
                      // Apply the override value (from typed or csv)
                      let valueToSet;
                      if (param.source === 'typed') {
                        valueToSet = String(param.value); // Convert to string for SurveyJS
                      } else if (param.source === 'csv') {
                        valueToSet = String(trial[param.value]); // Get from CSV column and convert to string
                      }
                      
                      if (valueToSet !== undefined && valueToSet !== null) {
                        question.defaultValue = valueToSet;
                      }
                    }
                  }
                }
              }
            } else if (parts.length === 3) {
              // Format: fieldType::componentName::property (for DynamicPlugin components)
              const [fieldType, componentName, propName] = parts;
              
              if (fieldType && componentName && propName) {
                // Find the component by name in the field array
                const fieldArray = trial[fieldType];
                if (Array.isArray(fieldArray)) {
                  const compIndex = fieldArray.findIndex(c => c.name === componentName);
                  if (compIndex !== -1) {
                    // Apply the override value (from typed or csv)
                    let valueToSet;
                    if (param.source === 'typed') {
                      valueToSet = param.value;
                    } else if (param.source === 'csv') {
                      valueToSet = trial[param.value];
                    }
                    
                    if (valueToSet !== undefined && valueToSet !== null) {
                      fieldArray[compIndex][propName] = valueToSet;
                    }
                  }
                }
              }
            } else {
              // Normal parameter (not nested survey question)
              if (param.source === 'typed' && param.value !== undefined && param.value !== null) {
                trial[key] = param.value;
              } else if (param.source === 'csv' && param.value !== undefined && param.value !== null) {
                trial[key] = trial[param.value];
              }
            }
          }
        });
      }
      
    },
    
    on_finish: function(data) {
      flankerScore(data, 4);
    
    
      const branchDecision = window.ExpBuilderBranching.decide(
        data, [1796771390832], [], 1796771390832
      );
      window.ExpBuilderNavigation?.requestBranch(data, branchDecision);
  
  },};
window.ExpBuilderNavigation?.registerTrial(1796771349449, arrow_4_timeline);



    
    const iti_4_timeline = {
    type: DynamicPlugin, components: jsPsych.timelineVariable("components_iti_4"),
response_components: jsPsych.timelineVariable("response_components_iti_4"),
trial_duration: jsPsych.timelineVariable("trial_duration_iti_4"),
response_ends_trial: jsPsych.timelineVariable("response_ends_trial_iti_4"),
data: {
    rt: "rt_iti_4",
    trial_id: 1796771390832,
    builder_id: 1796771390832,
    trial_name: "iti_4",
    isInLoop: true,
    branches: [1796771423939],
    branchConditions: [],
    defaultNextTrialId: 1796771423939,
  },
    
    on_start: function(trial) {
      // Then apply custom parameters from branching conditions (higher priority)
      const branchParameters = window.ExpBuilderNavigation?.takeParameters(trial.data?.builder_id ?? trial.data?.trial_id);

      if (branchParameters && typeof branchParameters === 'object') {
        Object.entries(branchParameters).forEach(([key, param]) => {
          if (param && param.source !== 'none') {
            // Parse key to check if it's a nested survey question
            const parts = key.split('::');
            
            if (parts.length === 4) {
              // Format: fieldType::componentName::survey_json::questionName
              const [fieldType, componentName, propName, questionName] = parts;
              
              if (fieldType && componentName && propName === 'survey_json' && questionName) {
                // Find the component by name in the field array
                const fieldArray = trial[fieldType];
                if (Array.isArray(fieldArray)) {
                  const compIndex = fieldArray.findIndex(c => c.name === componentName);
                  if (compIndex !== -1 && fieldArray[compIndex].survey_json) {
                    // Survey questions can live in a root "elements" array or
                    // inside "pages"; survey-core ignores page questions when
                    // both exist.
                    const findSurveyQuestion = (surveyJson, questionName) => {
                      if (!surveyJson) return undefined;
                      const lists = [];
                      if (Array.isArray(surveyJson.pages)) {
                        for (const page of surveyJson.pages) {
                          if (Array.isArray(page && page.elements)) lists.push(page.elements);
                        }
                      }
                      if (Array.isArray(surveyJson.elements)) lists.push(surveyJson.elements);
                      for (const list of lists) {
                        const found = list.find((item) => item && item.name === questionName);
                        if (found) return found;
                      }
                      return undefined;
                    };
                    const question = findSurveyQuestion(fieldArray[compIndex].survey_json, questionName);
                    
                    if (question) {
                      // Apply the override value (from typed or csv)
                      let valueToSet;
                      if (param.source === 'typed') {
                        valueToSet = String(param.value); // Convert to string for SurveyJS
                      } else if (param.source === 'csv') {
                        valueToSet = String(trial[param.value]); // Get from CSV column and convert to string
                      }
                      
                      if (valueToSet !== undefined && valueToSet !== null) {
                        question.defaultValue = valueToSet;
                      }
                    }
                  }
                }
              }
            } else if (parts.length === 3) {
              // Format: fieldType::componentName::property (for DynamicPlugin components)
              const [fieldType, componentName, propName] = parts;
              
              if (fieldType && componentName && propName) {
                // Find the component by name in the field array
                const fieldArray = trial[fieldType];
                if (Array.isArray(fieldArray)) {
                  const compIndex = fieldArray.findIndex(c => c.name === componentName);
                  if (compIndex !== -1) {
                    // Apply the override value (from typed or csv)
                    let valueToSet;
                    if (param.source === 'typed') {
                      valueToSet = param.value;
                    } else if (param.source === 'csv') {
                      valueToSet = trial[param.value];
                    }
                    
                    if (valueToSet !== undefined && valueToSet !== null) {
                      fieldArray[compIndex][propName] = valueToSet;
                    }
                  }
                }
              }
            } else {
              // Normal parameter (not nested survey question)
              if (param.source === 'typed' && param.value !== undefined && param.value !== null) {
                trial[key] = param.value;
              } else if (param.source === 'csv' && param.value !== undefined && param.value !== null) {
                trial[key] = trial[param.value];
              }
            }
          }
        });
      }
      
    },
    
    on_finish: function(data) {
    
    
      const branchDecision = window.ExpBuilderBranching.decide(
        data, [1796771423939], [], 1796771423939
      );
      window.ExpBuilderNavigation?.requestBranch(data, branchDecision);
  
  },};
window.ExpBuilderNavigation?.registerTrial(1796771390832, iti_4_timeline);

    const loop_1796771280563_procedure = {
      timeline: [fix_4_timeline, arrow_4_timeline, iti_4_timeline],
      timeline_variables: test_stimuli_loop_1796771280563.length ? test_stimuli_loop_1796771280563 : [{}],
      get repetitions() {
    return window.ExpBuilderNavigation?.remainingLoopRepetitions("loop_1796771280563", 1) ?? 1;
  },
  randomize_order: false,
  sample: { type: 'custom', fn: function(indices) {
    if (window.ExpBuilderNavigation) {
      return window.ExpBuilderNavigation.sampleLoop("loop_1796771280563", indices, true, false);
    }
    return jsPsych.randomization.shuffle(indices);
  } },
      

  data: {
    loop_id: "loop_1796771280563"
  },
};
window.ExpBuilderNavigation?.registerLoop("loop_1796771280563", loop_1796771280563_procedure, {"entryItemId":1796768030279,"nextItemId":null});
timeline.push(loop_1796771280563_procedure);



const test_stimuli_End = [{components: [{ type: "HtmlComponent", coordinates: {"x":0,"y":-7.93103448276}, zIndex: 1, stimulus: "<p id=\"i23f\" style=\"box-sizing: border-box;\"></p><h1 id=\"i4ki\" style=\"box-sizing: border-box; font-size: 40px; line-height: 50px;\">Fin del experimento</h1><p id=\"iizl\" style=\"box-sizing: border-box; font-size: 40px; line-height: 50px;\">Has completado la tarea.</p><p id=\"i80ur\" style=\"box-sizing: border-box; font-size: 40px; line-height: 50px;\">Agradecemos tu tiempo y participación.</p><p id=\"irs19\" style=\"box-sizing: border-box; font-size: 40px; line-height: 50px;\">Presiona «Finalizar» para concluir el experimento.</p><p id=\"ir0o8\" style=\"box-sizing: border-box;\"></p>", name: "HtmlComponent_1" }],
response_components: [{ type: "ButtonResponseComponent", coordinates: {"x":0,"y":-50}, zIndex: 2, choices: ["Finalizar"], button_color: "#ffffff", button_text_color: "#000000", button_border_radius: 10, button_border_color: "#000000", button_border_width: 1, button_padding: "6px 14px", name: "ButtonResponseComponent_1", _button_font_size_runtime_vw: 1.5625, component_id: "ButtonResponseComponent-1796771513229" }]}];
    const End_timeline = {
    type: DynamicPlugin, components: jsPsych.timelineVariable("components"),
response_components: jsPsych.timelineVariable("response_components"),

data: {
    rt: "rt",
    trial_id: 1796771423939,
    builder_id: 1796771423939,
    trial_name: "End",
    
    branches: [],
    branchConditions: [],
    defaultNextTrialId: null,
  },
    
    on_start: function(trial) {
      // Then apply custom parameters from branching conditions (higher priority)
      const branchParameters = window.ExpBuilderNavigation?.takeParameters(trial.data?.builder_id ?? trial.data?.trial_id);

      if (branchParameters && typeof branchParameters === 'object') {
        Object.entries(branchParameters).forEach(([key, param]) => {
          if (param && param.source !== 'none') {
            // Parse key to check if it's a nested survey question
            const parts = key.split('::');
            
            if (parts.length === 4) {
              // Format: fieldType::componentName::survey_json::questionName
              const [fieldType, componentName, propName, questionName] = parts;
              
              if (fieldType && componentName && propName === 'survey_json' && questionName) {
                // Find the component by name in the field array
                const fieldArray = trial[fieldType];
                if (Array.isArray(fieldArray)) {
                  const compIndex = fieldArray.findIndex(c => c.name === componentName);
                  if (compIndex !== -1 && fieldArray[compIndex].survey_json) {
                    // Survey questions can live in a root "elements" array or
                    // inside "pages"; survey-core ignores page questions when
                    // both exist.
                    const findSurveyQuestion = (surveyJson, questionName) => {
                      if (!surveyJson) return undefined;
                      const lists = [];
                      if (Array.isArray(surveyJson.pages)) {
                        for (const page of surveyJson.pages) {
                          if (Array.isArray(page && page.elements)) lists.push(page.elements);
                        }
                      }
                      if (Array.isArray(surveyJson.elements)) lists.push(surveyJson.elements);
                      for (const list of lists) {
                        const found = list.find((item) => item && item.name === questionName);
                        if (found) return found;
                      }
                      return undefined;
                    };
                    const question = findSurveyQuestion(fieldArray[compIndex].survey_json, questionName);
                    
                    if (question) {
                      // Apply the override value (from typed or csv)
                      let valueToSet;
                      if (param.source === 'typed') {
                        valueToSet = String(param.value); // Convert to string for SurveyJS
                      } else if (param.source === 'csv') {
                        valueToSet = String(trial[param.value]); // Get from CSV column and convert to string
                      }
                      
                      if (valueToSet !== undefined && valueToSet !== null) {
                        question.defaultValue = valueToSet;
                      }
                    }
                  }
                }
              }
            } else if (parts.length === 3) {
              // Format: fieldType::componentName::property (for DynamicPlugin components)
              const [fieldType, componentName, propName] = parts;
              
              if (fieldType && componentName && propName) {
                // Find the component by name in the field array
                const fieldArray = trial[fieldType];
                if (Array.isArray(fieldArray)) {
                  const compIndex = fieldArray.findIndex(c => c.name === componentName);
                  if (compIndex !== -1) {
                    // Apply the override value (from typed or csv)
                    let valueToSet;
                    if (param.source === 'typed') {
                      valueToSet = param.value;
                    } else if (param.source === 'csv') {
                      valueToSet = trial[param.value];
                    }
                    
                    if (valueToSet !== undefined && valueToSet !== null) {
                      fieldArray[compIndex][propName] = valueToSet;
                    }
                  }
                }
              }
            } else {
              // Normal parameter (not nested survey question)
              if (param.source === 'typed' && param.value !== undefined && param.value !== null) {
                trial[key] = param.value;
              } else if (param.source === 'csv' && param.value !== undefined && param.value !== null) {
                trial[key] = trial[param.value];
              }
            }
          }
        });
      }
      
    },
    
    on_finish: function(data) {
    
    
      const branchDecision = window.ExpBuilderBranching.decide(
        data, [], [], null
      );
      window.ExpBuilderNavigation?.requestBranch(data, branchDecision);
  
  },};
    const End_procedure = {
    timeline: 
    [End_timeline],
    timeline_variables: test_stimuli_End,
    };
    timeline.push(End_procedure);
  
window.ExpBuilderNavigation?.registerTrial(1796771423939, End_procedure);

    window.ExpBuilderNavigation?.attach(jsPsych, timeline);
    jsPsych.run(timeline);

    }

})().catch(error => {
  console.error('Public session could not start:', error);
  _showLoading('This session cannot start: ' + error.message + '. Pending responses are preserved.');
});

