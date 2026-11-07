import { normalizeOperator } from '../utils/operatorNormalizer.mjs'
import { promises as fs } from 'fs'

/**
 * QueryManager - Handles all query operations and strategies
 * 
 * Responsibilities:
 * - find(), findOne(), count(), query()
 * - findWithStreaming(), findWithIndexed()
 * - matchesCriteria(), extractQueryFields()
 * - Query strategies (INDEXED vs STREAMING)
 * - Result estimation
 */

export class QueryManager {
  constructor(database) {
    this.database = database
    this.opts = database.opts
    this.indexManager = database.indexManager
    this.fileHandler = database.fileHandler
    this.serializer = database.serializer
    this.usageStats = database.usageStats || {
      totalQueries: 0,
      indexedQueries: 0,
      streamingQueries: 0,
      indexedAverageTime: 0,
      streamingAverageTime: 0
    }
  }

  /**
   * Main find method with strategy selection
   * @param {Object} criteria - Query criteria
   * @param {Object} options - Query options
   * @returns {Promise<Array>} - Query results
   */
  async find(criteria, options = {}) {
    if (this.database.destroyed) throw new Error('Database is destroyed')
    if (!this.database.initialized) await this.database.init()
    
    // Rebuild indexes if needed (when index was corrupted/missing)
    await this.database._rebuildIndexesIfNeeded()
    
    // Manual save is now the responsibility of the application
    
    // Preprocess query to handle array field syntax automatically
    const processedCriteria = this.preprocessQuery(criteria)
    
    const finalCriteria = processedCriteria
    
    // Validate strict indexed mode before processing
    if (this.opts.indexedQueryMode === 'strict') {
      this.validateStrictQuery(finalCriteria, options);
    }
    
    const startTime = Date.now();
    this.usageStats.totalQueries++;

    try {
      // Decide which strategy to use
      const strategy = this.shouldUseStreaming(finalCriteria, options);
      
      let results = [];
      
      if (strategy === 'streaming') {
        results = await this.findWithStreaming(finalCriteria, options);
        this.usageStats.streamingQueries++;
        this.updateAverageTime('streaming', Date.now() - startTime);
      } else {
        results = await this.findWithIndexed(finalCriteria, options);
        this.usageStats.indexedQueries++;
        this.updateAverageTime('indexed', Date.now() - startTime);
      }

      if (this.opts.debugMode) {
        const time = Date.now() - startTime;
        console.log(`⏱️ Query completed in ${time}ms using ${strategy} strategy`);
        console.log(`📊 Results: ${results.length} records`);
        console.log(`📊 Results type: ${typeof results}, isArray: ${Array.isArray(results)}`);
      }

      return results;

    } catch (error) {
      if (this.opts.debugMode) {
        console.error('❌ Query failed:', error);
      }
      throw error;
    }
  }

  /**
   * Find one record
   * @param {Object} criteria - Query criteria
   * @param {Object} options - Query options
   * @returns {Promise<Object|null>} - First matching record or null
   */
  async findOne(criteria, options = {}) {
    if (this.database.destroyed) throw new Error('Database is destroyed')
    if (!this.database.initialized) await this.database.init()
    // Manual save is now the responsibility of the application
    
    // Preprocess query to handle array field syntax automatically
    const processedCriteria = this.preprocessQuery(criteria)
    
    // Validate strict indexed mode before processing
    if (this.opts.indexedQueryMode === 'strict') {
      this.validateStrictQuery(processedCriteria, options);
    }
    
    const startTime = Date.now();
    this.usageStats.totalQueries++;

    try {
      // Decide which strategy to use
      const strategy = this.shouldUseStreaming(processedCriteria, options);
      
      let results = [];
      
      if (strategy === 'streaming') {
        results = await this.findWithStreaming(processedCriteria, { ...options, limit: 1 });
        this.usageStats.streamingQueries++;
        this.updateAverageTime('streaming', Date.now() - startTime);
      } else {
        results = await this.findWithIndexed(processedCriteria, { ...options, limit: 1 });
        this.usageStats.indexedQueries++;
        this.updateAverageTime('indexed', Date.now() - startTime);
      }

      if (this.opts.debugMode) {
        const time = Date.now() - startTime;
        console.log(`⏱️ findOne completed in ${time}ms using ${strategy} strategy`);
        console.log(`📊 Results: ${results.length} record(s)`);
      }

      // Return the first result or null if no results found
      return results.length > 0 ? results[0] : null;

    } catch (error) {
      if (this.opts.debugMode) {
        console.error('❌ findOne failed:', error);
      }
      throw error;
    }
  }

  /**
   * Count records matching criteria
   * @param {Object} criteria - Query criteria
   * @param {Object} options - Query options
   * @returns {Promise<number>} - Count of matching records
   */
  async count(criteria, options = {}) {
    if (this.database.destroyed) throw new Error('Database is destroyed')
    if (!this.database.initialized) await this.database.init()
    
    // Rebuild indexes if needed (when index was corrupted/missing)
    await this.database._rebuildIndexesIfNeeded()
    
    // Manual save is now the responsibility of the application
    
    // Validate strict indexed mode before processing
    if (this.opts.indexedQueryMode === 'strict') {
      this.validateStrictQuery(criteria, options);
    }
    
    // Use the same strategy as find method
    const strategy = this.shouldUseStreaming(criteria, options);
    
    let count = 0;
    
    if (strategy === 'streaming') {
      // Use streaming approach for non-indexed fields or large result sets
      const results = await this.findWithStreaming(criteria, options);
      count = results.length;
    } else {
      try {
        await this.database._ensureLazyIndexLoaded()
      } catch (error) {
        if (this.opts.debugMode) {
          console.log('⚠️ _ensureLazyIndexLoaded failed in count, falling back to streaming', error.message || error)
        }
        const streamingResults = await this.findWithStreaming(criteria, { ...options, forceFullScan: true })
        return streamingResults.length
      }
      // This avoids reading actual records from the file - much faster!
      const lineNumbers = this.indexManager.query(criteria, options);
      
      if (lineNumbers.size === 0) {
        const missingIndexedFields = this._getIndexedFieldsWithMissingData(criteria)
        if (missingIndexedFields.length > 0 && this._hasAnyRecords()) {
          // Try to rebuild index before falling back to streaming (only if allowIndexRebuild is true)
          if (this.database.opts.allowIndexRebuild) {
            if (this.opts.debugMode) {
              console.log(`⚠️ Indexed count returned 0 because index data is missing for: ${missingIndexedFields.join(', ')}. Attempting index rebuild...`);
            }
            this.database._indexRebuildNeeded = true
            await this.database._rebuildIndexesIfNeeded()
            
            // Retry indexed query after rebuild
            const retryLineNumbers = this.indexManager.query(criteria, options)
            if (retryLineNumbers.size > 0) {
              if (this.opts.debugMode) {
                console.log(`✅ Index rebuild successful, using indexed strategy.`);
              }
              count = retryLineNumbers.size
            } else {
              // Still no results after rebuild, fall back to streaming
              if (this.opts.debugMode) {
                console.log(`⚠️ Index rebuild did not help, falling back to streaming count.`);
              }
              const streamingResults = await this.findWithStreaming(criteria, { ...options, forceFullScan: true })
              count = streamingResults.length
            }
          } else {
            // allowIndexRebuild is false, fall back to streaming
            if (this.opts.debugMode) {
              console.log(`⚠️ Indexed count returned 0 because index data is missing for: ${missingIndexedFields.join(', ')}. Falling back to streaming count.`);
            }
            const streamingResults = await this.findWithStreaming(criteria, { ...options, forceFullScan: true })
            count = streamingResults.length
          }
        } else {
          count = 0
        }
      } else {
        count = lineNumbers.size;
      }
    }
    
    return count;
  }

  /**
   * Compatibility method that redirects to find
   * @param {Object} criteria - Query criteria
   * @param {Object} options - Query options
   * @returns {Promise<Array>} - Query results
   */
  async query(criteria, options = {}) {
    return this.find(criteria, options)
  }

  /**
   * Find using streaming strategy with pre-filtering optimization
   * @param {Object} criteria - Query criteria
   * @param {Object} options - Query options
   * @returns {Promise<Array>} - Query results
   */
  async findWithStreaming(criteria, options = {}) {
    const streamingOptions = { ...options }
    const forceFullScan = streamingOptions.forceFullScan === true
    delete streamingOptions.forceFullScan

    if (this.opts.debugMode) {
      if (forceFullScan) {
        console.log('🌊 Using streaming strategy (forced full scan to bypass missing index data)');
      } else {
        console.log('🌊 Using streaming strategy');
      }
    }
    
    if (!forceFullScan) {
      // OPTIMIZATION: Try to use indices for pre-filtering when possible
      const indexableFields = this._getIndexableFields(criteria);
      if (indexableFields.length > 0) {
        try {
          await this.database._ensureLazyIndexLoaded()
        } catch (error) {
          if (this.opts.debugMode) {
            console.log('⚠️ _ensureLazyIndexLoaded failed, falling back to full streaming', error.message || error)
          }
          return this._streamAllRecords(criteria, streamingOptions)
        }

        const usableIndexableFields = indexableFields.filter(field => this.indexManager.hasUsableIndexData(field));
        if (usableIndexableFields.length !== indexableFields.length) {
          if (this.opts.debugMode) {
            console.log('🌊 Falling back to full streaming because some indexed fields lack usable index data');
          }
          return this._streamAllRecords(criteria, streamingOptions)
        }

        if (this.opts.debugMode) {
          console.log(`🌊 Using pre-filtered streaming with ${indexableFields.length} indexable fields`);
        }
        
        // Use indices to pre-filter and reduce streaming scope
        const preFilterCriteria = this._extractIndexableCriteria(criteria);
        const preFilteredLines = this.indexManager.query(preFilterCriteria, streamingOptions);

        // Fields answered by the pre-filter already match, so the streaming matcher
        // only evaluates the residual conditions (instead of re-checking everything).
        const preFilteredFields = this._collectCriteriaFields(preFilterCriteria);

        // Stream only the pre-filtered records
        return this._streamPreFilteredRecords(preFilteredLines, criteria, {
          ...streamingOptions,
          _prefilteredFields: preFilteredFields
        });
      }
    }
    
    // Fallback to full streaming
    if (this.opts.debugMode) {
      console.log('🌊 Using full streaming (no indexable fields found or forced)');
    }
    
    return this._streamAllRecords(criteria, streamingOptions);
  }

  /**
   * Whether a single field condition can/should be answered by the index during
   * pre-filtering (so the LEAST number of entries is streamed).
   *
   * - Raw RegExp is pre-filterable only on string/term indexes (IndexManager.query
   *   resolves it via the index keys). Regex on numeric indexes -> residual.
   * - Complement operators ($ne/$nin) expand to nearly every record, so they are
   *   NOT pre-filtered: they are applied LAST, on the minimal candidate set, by the
   *   streaming matcher. (CHANGELOG [2.2.5])
   */
  _canPrefilterFieldCondition(field, condition) {
    if (!this.indexManager?.opts?.indexes?.[field]) return false
    if (condition instanceof RegExp) {
      const idxType = this.indexManager.opts.indexes[field]
      return idxType !== 'number' && idxType !== 'array:number'
    }
    if (condition && typeof condition === 'object' && !Array.isArray(condition)) {
      const ops = Object.keys(condition).map(op => normalizeOperator(op))
      if (ops.some(op => op === '$ne' || op === '$nin')) return false
    }
    return true
  }

  /**
   * Get indexable fields from criteria
   * @param {Object} criteria - Query criteria
   * @returns {Array} - Array of indexable field names
   */
  _getIndexableFields(criteria) {
    const indexableFields = [];
    
    if (!criteria || typeof criteria !== 'object') {
      return indexableFields;
    }
    
    // Handle $and conditions
    if (criteria.$and && Array.isArray(criteria.$and)) {
      for (const andCondition of criteria.$and) {
        indexableFields.push(...this._getIndexableFields(andCondition));
      }
    }

    // Handle $or conditions - only when EVERY branch is pre-filterable, otherwise
    // the union would narrow the candidate set and lose rows.
    if (criteria.$or && Array.isArray(criteria.$or) && criteria.$or.length > 0) {
      const orCriteria = criteria.$or.map(condition => this._extractIndexableCriteria(condition));
      if (orCriteria.every(condition => Object.keys(condition).length > 0)) {
        for (const condition of orCriteria) {
          indexableFields.push(...this._getIndexableFields(condition));
        }
      }
    }
    
    // Handle regular field conditions
    for (const [field, condition] of Object.entries(criteria)) {
      if (field.startsWith('$')) continue; // Skip logical operators
      
      // Pre-filter with the index only what it can answer minimally; everything
      // else is applied LAST over the streamed candidates (filter last, stream least).
      if (!this._canPrefilterFieldCondition(field, condition)) {
        continue;
      }
      
      if (this.indexManager.opts.indexes && this.indexManager.opts.indexes[field]) {
        indexableFields.push(field);
      }
    }
    
    return [...new Set(indexableFields)]; // Remove duplicates
  }

  /**
   * Extract indexable criteria for pre-filtering
   * @param {Object} criteria - Full query criteria
   * @returns {Object} - Criteria with only indexable fields
   */
  _extractIndexableCriteria(criteria) {
    if (!criteria || typeof criteria !== 'object') {
      return {};
    }
    
    const indexableCriteria = {};
    
    // Handle $and conditions
    if (criteria.$and && Array.isArray(criteria.$and)) {
      const indexableAndConditions = criteria.$and
        .map(andCondition => this._extractIndexableCriteria(andCondition))
        .filter(condition => Object.keys(condition).length > 0);
      
      if (indexableAndConditions.length > 0) {
        indexableCriteria.$and = indexableAndConditions;
      }
    }

    // Handle $or conditions - a branch that cannot be pre-filtered would make the
    // union too narrow, so $or is only pre-filterable when every branch is.
    if (criteria.$or && Array.isArray(criteria.$or) && criteria.$or.length > 0) {
      const indexableOrConditions = criteria.$or
        .map(orCondition => this._extractIndexableCriteria(orCondition));

      if (indexableOrConditions.every(condition => Object.keys(condition).length > 0)) {
        indexableCriteria.$or = indexableOrConditions;
      }
    }
    
    // Handle $not operator - include it if it can be processed by IndexManager
    if (criteria.$not && typeof criteria.$not === 'object') {
      // Check if $not condition contains only indexable fields
      const notFields = Object.keys(criteria.$not);
      const allNotFieldsIndexed = notFields.every(field => 
        this.indexManager.opts.indexes && this.indexManager.opts.indexes[field]
      );
      
      if (allNotFieldsIndexed && notFields.length > 0) {
        // Extract indexable criteria from $not condition
        const indexableNotCriteria = this._extractIndexableCriteria(criteria.$not);
        if (Object.keys(indexableNotCriteria).length > 0) {
          indexableCriteria.$not = indexableNotCriteria;
        }
      }
    }
    
    // Handle regular field conditions
    for (const [field, condition] of Object.entries(criteria)) {
      if (field.startsWith('$')) continue; // Skip logical operators (already handled above)
      
      // Pre-filter with the index only what it can answer minimally; complement/
      // numeric-regex conditions are left residual and applied LAST on the candidates.
      if (!this._canPrefilterFieldCondition(field, condition)) {
        continue;
      }
      
      if (this.indexManager.opts.indexes && this.indexManager.opts.indexes[field]) {
        indexableCriteria[field] = condition;
      }
    }
    
    return indexableCriteria;
  }

  /**
   * Collect every field referenced by criteria, including inside $and/$or/$not
   * @param {Object} criteria - Criteria to inspect
   * @param {Set<string>} accumulator - Fields collected so far
   * @returns {Set<string>} - Field names
   */
  _collectCriteriaFields(criteria, accumulator = new Set()) {
    if (!criteria || typeof criteria !== 'object') {
      return accumulator;
    }

    if (Array.isArray(criteria)) {
      for (const condition of criteria) {
        this._collectCriteriaFields(condition, accumulator);
      }
      return accumulator;
    }

    for (const [field, value] of Object.entries(criteria)) {
      if (field === '$and' || field === '$or') {
        this._collectCriteriaFields(value, accumulator);
        continue;
      }

      if (field === '$not') {
        // $not is negated, so its fields are not "already matched" by the pre-filter
        continue;
      }

      if (field.startsWith('$')) continue;

      accumulator.add(field);
    }

    return accumulator;
  }

  /**
   * Determine whether the database currently has any records (persisted or pending)
   * @returns {boolean}
   */
  _hasAnyRecords() {
    if (!this.database) {
      return false
    }

    if (Array.isArray(this.database.offsets) && this.database.offsets.length > 0) {
      return true
    }

    if (Array.isArray(this.database.writeBuffer) && this.database.writeBuffer.length > 0) {
      return true
    }

    if (typeof this.database.length === 'number' && this.database.length > 0) {
      return true
    }

    return false
  }

  /**
   * Extract all indexed fields referenced in the criteria
   * @param {Object} criteria
   * @param {Set<string>} accumulator
   * @returns {Array<string>}
   */
  _extractIndexedFields(criteria, accumulator = new Set()) {
    if (!criteria) {
      return Array.from(accumulator)
    }

    if (Array.isArray(criteria)) {
      for (const item of criteria) {
        this._extractIndexedFields(item, accumulator)
      }
      return Array.from(accumulator)
    }

    if (typeof criteria !== 'object') {
      return Array.from(accumulator)
    }

    for (const [key, value] of Object.entries(criteria)) {
      if (key.startsWith('$')) {
        this._extractIndexedFields(value, accumulator)
        continue
      }

      accumulator.add(key)

      if (Array.isArray(value)) {
        for (const nested of value) {
          this._extractIndexedFields(nested, accumulator)
        }
      }
    }

    return Array.from(accumulator)
  }

  /**
   * Identify indexed fields present in criteria whose index data is missing
   * @param {Object} criteria
   * @returns {Array<string>}
   */
  _getIndexedFieldsWithMissingData(criteria) {
    if (!this.indexManager || !criteria) {
      return []
    }

    const indexedFields = this._extractIndexedFields(criteria)
    const missing = []

    for (const field of indexedFields) {
      if (!this.indexManager.isFieldIndexed(field)) {
        continue
      }

      if (!this.indexManager.hasUsableIndexData(field)) {
        missing.push(field)
      }
    }

    return missing
  }

  /**
   * OPTIMIZATION 4: Stream pre-filtered records using line numbers from indices with partial index optimization
   * @param {Set} preFilteredLines - Line numbers from index query
   * @param {Object} criteria - Full query criteria
   * @param {Object} options - Query options
   * @returns {Promise<Array>} - Query results
   */
  async _streamPreFilteredRecords(preFilteredLines, criteria, options = {}) {
    if (preFilteredLines.size === 0) {
      return [];
    }
    
    const results = [];
    const lineNumbers = Array.from(preFilteredLines);
    
    // OPTIMIZATION 4: Sort line numbers for efficient file reading
    lineNumbers.sort((a, b) => a - b);
    
    // OPTIMIZATION 4: Use batch reading for better performance
    const batchSize = Math.min(1000, lineNumbers.length); // Read in batches of 1000
    const batches = [];
    
    for (let i = 0; i < lineNumbers.length; i += batchSize) {
      batches.push(lineNumbers.slice(i, i + batchSize));
    }
    
    const persistedCount = Array.isArray(this.database.offsets) ? this.database.offsets.length : 0
    const fileLineNumbers = []
    const writeBufferLineNumbers = []

    for (const lineNumber of lineNumbers) {
      if (lineNumber >= persistedCount) {
        writeBufferLineNumbers.push(lineNumber)
      } else {
        fileLineNumbers.push(lineNumber)
      }
    }

    if (fileLineNumbers.length > 0) {
      const fileBatches = []
      for (let i = 0; i < fileLineNumbers.length; i += batchSize) {
        fileBatches.push(fileLineNumbers.slice(i, i + batchSize));
      }

      for (const batch of fileBatches) {
        // OPTIMIZATION: Use ranges instead of reading entire file
        const ranges = this.database.getRanges(batch);
        const groupedRanges = await this.fileHandler.groupedRanges(ranges);
        
        const fd = await fs.open(this.fileHandler.file, 'r');
        
        try {
          for (const groupedRange of groupedRanges) {
            for await (const row of this.fileHandler.readGroupedRange(groupedRange, fd)) {
              if (row.line && row.line.trim()) {
                try {
                  const record = this.database.serializer.deserialize(row.line);
                  
                  if (this._matchesCriteriaOptimized(record, criteria, options)) {
                    const recordWithTerms = options.restoreTerms !== false ? 
                      this.database.restoreTermIdsAfterDeserialization(record) : 
                      record
                    results.push(recordWithTerms);
                    
                    if (options.limit && results.length >= options.limit) {
                      return this._applyOrdering(results, options);
                    }
                  }
                } catch (error) {
                  continue;
                }
              }
            }
          }
        } finally {
          await fd.close();
        }
      }
    }

    if (writeBufferLineNumbers.length > 0) {
      writeBufferLineNumbers.sort((a, b) => a - b)
      for (const lineNumber of writeBufferLineNumbers) {
        const writeBufferIndex = lineNumber - persistedCount
        const record = this.database.writeBuffer[writeBufferIndex]
        if (!record) continue

        if (this._matchesCriteriaOptimized(record, criteria, options)) {
          const recordWithTerms = options.restoreTerms !== false ? 
            this.database.restoreTermIdsAfterDeserialization(record) : 
            record
          results.push(recordWithTerms)

          if (options.limit && results.length >= options.limit) {
            return this._applyOrdering(results, options);
          }
        }
      }
    }

    return this._applyOrdering(results, options);
  }

  /**
   * OPTIMIZATION 4: Optimized criteria matching for pre-filtered records
   * @param {Object} record - Record to check
   * @param {Object} criteria - Filter criteria
   * @param {Object} options - Query options
   * @returns {boolean} - True if matches
   */
  _matchesCriteriaOptimized(record, criteria, options = {}) {
    if (!criteria || Object.keys(criteria).length === 0) {
      return true;
    }

    // Handle $not operator at the top level
    if (criteria.$not && typeof criteria.$not === 'object') {
      // For $not conditions, we need to negate the result
      // IMPORTANT: For $not conditions, we should NOT skip pre-filtered fields
      // because we need to evaluate the actual field values to determine exclusion
      
      // Use the regular matchesCriteria method for $not conditions to ensure proper field evaluation
      const notResult = this.matchesCriteria(record, criteria.$not, options);
      return !notResult;
    }

    // OPTIMIZATION 4: Skip only the fields that the pre-filter actually answered
    const prefilteredFields = options._prefilteredFields instanceof Set
      ? options._prefilteredFields
      : new Set(this._getIndexableFields(criteria));
    
    // Handle explicit logical operators at the top level
    if (criteria.$or && Array.isArray(criteria.$or)) {
      let orMatches = false;
      for (const orCondition of criteria.$or) {
        if (this._matchesCriteriaOptimized(record, orCondition, options)) {
          orMatches = true;
          break;
        }
      }
      
      if (!orMatches) {
        return false;
      }
    } else if (criteria.$and && Array.isArray(criteria.$and)) {
      for (const andCondition of criteria.$and) {
        if (!this._matchesCriteriaOptimized(record, andCondition, options)) {
          return false;
        }
      }
    }

    // Handle individual field conditions (exclude logical operators and pre-filtered fields)
    for (const [field, condition] of Object.entries(criteria)) {
      if (field.startsWith('$')) continue;
      
      // OPTIMIZATION 4: Skip fields that were already pre-filtered
      if (prefilteredFields.has(field)) {
        continue;
      }
      
      if (!this.matchesFieldCondition(record, field, condition, options)) {
        return false;
      }
    }

    if (criteria.$or && Array.isArray(criteria.$or)) {
      return true;
    }

    return true;
  }

  /**
   * OPTIMIZATION 4: Apply ordering to results
   * @param {Array} results - Results to order
   * @param {Object} options - Query options
   * @returns {Array} - Ordered results
   */
  _applyOrdering(results, options) {
    if (options.orderBy) {
      const [field, direction = 'asc'] = options.orderBy.split(' ');
      results.sort((a, b) => {
        if (a[field] > b[field]) return direction === 'asc' ? 1 : -1;
        if (a[field] < b[field]) return direction === 'asc' ? -1 : 1;
        return 0;
      });
    }
    
    return results;
  }

  /**
   * Stream all records (fallback method)
   * @param {Object} criteria - Query criteria
   * @param {Object} options - Query options
   * @returns {Promise<Array>} - Query results
   */
  async _streamAllRecords(criteria, options = {}) {
    const memoryLimit = options.limit || undefined;
    const streamingOptions = { ...options, limit: memoryLimit };
    
    const results = await this.fileHandler.readWithStreaming(criteria, streamingOptions, (record, criteria) => {
      return this.matchesCriteria(record, criteria, options);
    }, this.serializer || null);

    // SPACE OPTIMIZATION: Restore term IDs to terms for user (unless disabled)
    const resultsWithTerms = options.restoreTerms !== false ?
      results.map(record => this.database.restoreTermIdsAfterDeserialization(record)) :
      results;
    
    // Apply ordering if specified
    if (options.orderBy) {
      const [field, direction = 'asc'] = options.orderBy.split(' ');
      resultsWithTerms.sort((a, b) => {
        if (a[field] > b[field]) return direction === 'asc' ? 1 : -1;
        if (a[field] < b[field]) return direction === 'asc' ? -1 : 1;
        return 0;
      });
    }
    
    return resultsWithTerms;
  }

  /**
   * Find using indexed search strategy with real streaming
   * @param {Object} criteria - Query criteria
   * @param {Object} options - Query options
   * @returns {Promise<Array>} - Query results
   */
  async findWithIndexed(criteria, options = {}) {
    if (this.opts.debugMode) {
      console.log('📊 Using indexed strategy with real streaming');
    }
    
    try {
      await this.database._ensureLazyIndexLoaded()
    } catch (error) {
      if (this.opts.debugMode) {
        console.log('⚠️ _ensureLazyIndexLoaded failed, falling back to full streaming', error.message || error)
      }
      return this.findWithStreaming(criteria, { ...options, forceFullScan: true })
    }

    // Swap detection: if another process atomically replaced the data file, the
    // in-memory offsets/index describe the previous file. Reload cleanly, or -
    // when a writer sentinel is present / the clean reload fails - fall back to
    // a full streaming scan so stale byte offsets are never used on the new file.
    const refreshStatus = await this.database._refreshFromDiskIfChanged()
    if (refreshStatus === 'busy') {
      if (this.opts.debugMode) {
        console.log('⚠️ findWithIndexed: file busy (writer active) or clean reload failed, falling back to full streaming')
      }
      return this.findWithStreaming(criteria, { ...options, forceFullScan: true })
    }

    let results = []
    const limit = options.limit // No default limit - return all results unless explicitly limited

    // Use IndexManager to get line numbers, then read specific records
    const lineNumbers = this.indexManager.query(criteria, options)
    if (this.opts.debugMode) {
      console.log(`🔍 IndexManager returned ${lineNumbers.size} line numbers:`, Array.from(lineNumbers))
    }
    
    if (lineNumbers.size === 0) {
      const missingIndexedFields = this._getIndexedFieldsWithMissingData(criteria)
      if (missingIndexedFields.length > 0 && this._hasAnyRecords()) {
        // Try to rebuild index before falling back to streaming (only if allowIndexRebuild is true)
        if (this.database.opts.allowIndexRebuild) {
          if (this.opts.debugMode) {
            console.log(`⚠️ Indexed query returned no results because index data is missing for: ${missingIndexedFields.join(', ')}. Attempting index rebuild...`)
          }
          this.database._indexRebuildNeeded = true
          await this.database._rebuildIndexesIfNeeded()
          
          // Retry indexed query after rebuild
          const retryLineNumbers = this.indexManager.query(criteria, options)
          if (retryLineNumbers.size > 0) {
            if (this.opts.debugMode) {
              console.log(`✅ Index rebuild successful, using indexed strategy.`)
            }
            // Update lineNumbers to use rebuilt index results
            lineNumbers.clear()
            for (const lineNumber of retryLineNumbers) {
              lineNumbers.add(lineNumber)
            }
          } else {
            // Still no results after rebuild, fall back to streaming
            if (this.opts.debugMode) {
              console.log(`⚠️ Index rebuild did not help, falling back to streaming.`)
            }
            return this.findWithStreaming(criteria, { ...options, forceFullScan: true })
          }
        } else {
          // allowIndexRebuild is false, fall back to streaming
          if (this.opts.debugMode) {
            console.log(`⚠️ Indexed query returned no results because index data is missing for: ${missingIndexedFields.join(', ')}. Falling back to streaming.`)
          }
          return this.findWithStreaming(criteria, { ...options, forceFullScan: true })
        }
      }
    }
    
    // Read specific records using the line numbers
    if (lineNumbers.size > 0) {
      const lineNumbersArray = Array.from(lineNumbers)
      const persistedCount = Array.isArray(this.database.offsets) ? this.database.offsets.length : 0
      
      // Separate lineNumbers into file records and writeBuffer records
      const fileLineNumbers = []
      const writeBufferLineNumbers = []
      
      for (const lineNumber of lineNumbersArray) {
        if (lineNumber >= persistedCount) {
          // This lineNumber points to writeBuffer
          writeBufferLineNumbers.push(lineNumber)
        } else {
          // This lineNumber points to file
          fileLineNumbers.push(lineNumber)
        }
      }
      
      // Read records from file
      if (fileLineNumbers.length > 0) {
        const ranges = this.database.getRanges(fileLineNumbers)
        if (ranges.length > 0) {
          const groupedRanges = await this.database.fileHandler.groupedRanges(ranges)
          
          const fd = await fs.open(this.database.fileHandler.file, 'r')
          
          try {
            for (const groupedRange of groupedRanges) {
              for await (const row of this.database.fileHandler.readGroupedRange(groupedRange, fd)) {
                try {
                  const record = this.database.serializer.deserialize(row.line)
                  const recordWithTerms = options.restoreTerms !== false ? 
                    this.database.restoreTermIdsAfterDeserialization(record) : 
                    record
                  recordWithTerms._ = row._
                  results.push(recordWithTerms)
                  if (limit && results.length >= limit) break
                } catch (error) {
                  // Skip invalid lines
                }
              }
              if (limit && results.length >= limit) break
            }
          } finally {
            await fd.close()
          }
        }
      }
      
      // Read records from writeBuffer
      if (writeBufferLineNumbers.length > 0 && this.database.writeBuffer) {
        for (const lineNumber of writeBufferLineNumbers) {
          if (limit && results.length >= limit) break
          
          const writeBufferIndex = lineNumber - persistedCount
          if (writeBufferIndex >= 0 && writeBufferIndex < this.database.writeBuffer.length) {
            const record = this.database.writeBuffer[writeBufferIndex]
            if (record) {
              const recordWithTerms = options.restoreTerms !== false ? 
                this.database.restoreTermIdsAfterDeserialization(record) : 
                record
              recordWithTerms._ = lineNumber
              results.push(recordWithTerms)
            }
          }
        }
      }
    }
    
    if (options.orderBy) {
      const [field, direction = 'asc'] = options.orderBy.split(' ')
      results.sort((a, b) => {
        if (a[field] > b[field]) return direction === 'asc' ? 1 : -1
        if (a[field] < b[field]) return direction === 'asc' ? -1 : 1
        return 0;
      })
    }
    return results
  }

  /**
   * Check if a record matches criteria
   * @param {Object} record - Record to check
   * @param {Object} criteria - Filter criteria
   * @param {Object} options - Query options (for caseInsensitive, etc.)
   * @returns {boolean} - True if matches
   */
  matchesCriteria(record, criteria, options = {}) {
    
    if (!criteria || Object.keys(criteria).length === 0) {
      return true;
    }

    // Handle explicit logical operators at the top level
    if (criteria.$or && Array.isArray(criteria.$or)) {
      let orMatches = false;
      for (const orCondition of criteria.$or) {
        if (this.matchesCriteria(record, orCondition, options)) {
          orMatches = true;
          break;
        }
      }
      
      // If $or doesn't match, return false immediately
      if (!orMatches) {
        return false;
      }
      
      // If $or matches, continue to check other conditions if they exist
      // Don't return true yet - we need to check other conditions
    } else if (criteria.$and && Array.isArray(criteria.$and)) {
      for (const andCondition of criteria.$and) {
        if (!this.matchesCriteria(record, andCondition, options)) {
          return false;
        }
      }
      // $and matches, continue to check other conditions if they exist
    }

    // Handle individual field conditions and $not operator
    for (const [field, condition] of Object.entries(criteria)) {
      // Skip logical operators that are handled above
      if (field.startsWith('$') && field !== '$not') {
        continue;
      }
      
      if (field === '$not') {
        // Handle $not operator - it should negate the result of its condition
        if (typeof condition === 'object' && condition !== null) {
          // Empty $not condition should not exclude anything
          if (Object.keys(condition).length === 0) {
            continue; // Don't exclude anything
          }
          
          // Check if the $not condition matches - if it does, this record should be excluded
          if (this.matchesCriteria(record, condition, options)) {
            return false; // Exclude this record
          }
        }
      } else {
        // Handle regular field conditions
        if (!this.matchesFieldCondition(record, field, condition, options)) {
          return false;
        }
      }
    }

    // If we have $or conditions and they matched, return true
    if (criteria.$or && Array.isArray(criteria.$or)) {
      return true;
    }

    // For other cases (no $or, or $and, or just field conditions), return true if we got this far
    return true;
  }

  /**
   * Check if a field matches a condition
   * @param {Object} record - Record to check
   * @param {string} field - Field name
   * @param {*} condition - Condition to match
   * @param {Object} options - Query options
   * @returns {boolean} - True if matches
   */
  matchesFieldCondition(record, field, condition, options = {}) {
    let value = record[field];

    // Debug logging for all field conditions - SAMPLED: only the first record of
    // each query logs per field, so a full streaming scan (which calls this for
    // every record) does not spam the console with one line per record.
    if (this.database.opts.debugMode) {
      if (!options._dbFieldLog) options._dbFieldLog = {};
      if (!options._dbFieldLog[field]) {
        options._dbFieldLog[field] = true;
        console.log(`🔍 Checking field '${field}':`, { value, condition, record: record.name || record.id });
      }
    }

    // Debug logging for term mapping fields (sampled the same way)
    if (this.database.opts.termMapping && Object.keys(this.database.opts.indexes || {}).includes(field)) {
      if (this.database.opts.debugMode) {
        if (!options._dbFieldLog) options._dbFieldLog = {};
        if (!options._dbFieldLog[`tm:${field}`]) {
          options._dbFieldLog[`tm:${field}`] = true;
          console.log(`🔍 Checking term mapping field '${field}':`, { value, condition, record: record.name || record.id });
        }
      }
    }

    // Term-mapped array fields store numeric term IDs, so both sides are translated
    // to terms here; otherwise string queries would never match on the streaming path.
    if (Array.isArray(value) && this._isTermMappingField(field)) {
      value = this._termIdsToTerms(value);
      condition = this._normalizeTermCondition(condition);
    }

    // Handle null/undefined values
    if (value === null || value === undefined) {
      return condition === null || condition === undefined;
    }

    // Handle regex conditions (MUST come before object check since RegExp is an object)
    if (condition instanceof RegExp) {
      // For array fields, test regex against each element
      if (Array.isArray(value)) {
        return value.some(element => condition.test(String(element)));
      }
      // For non-array fields, test regex against the value directly
      return condition.test(String(value));
    }

    // Handle array conditions
    if (Array.isArray(condition)) {
      // For array fields, check if any element in the field matches any element in the condition
      if (Array.isArray(value)) {
        return condition.some(condVal => value.includes(condVal));
      }
      // For non-array fields, check if value is in condition
      return condition.includes(value);
    }

    // Handle object conditions (operators)
    if (typeof condition === 'object' && !Array.isArray(condition)) {
      for (const [operator, operatorValue] of Object.entries(condition)) {
        const normalizedOperator = normalizeOperator(operator);
        if (!this.matchesOperator(value, normalizedOperator, operatorValue, options)) {
          return false;
        }
      }
      return true;
    }

    // Handle case-insensitive string comparison
    if (options.caseInsensitive && typeof value === 'string' && typeof condition === 'string') {
      return value.toLowerCase() === condition.toLowerCase();
    }

    // Handle direct array field search (e.g., { nameTerms: 'channel' })
    if (Array.isArray(value) && typeof condition === 'string') {
      return value.includes(condition);
    }

    // Simple equality
    return value === condition;
  }

  /**
   * Check if a value matches an operator condition
   * @param {*} value - Value to check
   * @param {string} operator - Operator
   * @param {*} operatorValue - Operator value
   * @param {Object} options - Query options
   * @returns {boolean} - True if matches
   */
  matchesOperator(value, operator, operatorValue, options = {}) {
    switch (operator) {
      case '$eq':
        return value === operatorValue;
      case '$gt':
        return value > operatorValue;
      case '$gte':
        return value >= operatorValue;
      case '$lt':
        return value < operatorValue;
      case '$lte':
        return value <= operatorValue;
      case '$ne':
        return value !== operatorValue;
      case '$not':
        // $not operator should be handled at the criteria level, not field level
        // This is a fallback for backward compatibility
        return value !== operatorValue;
      case '$in':
        if (Array.isArray(value)) {
          // For array fields, check if any element in the array matches any value in operatorValue
          return Array.isArray(operatorValue) && operatorValue.some(opVal => value.includes(opVal));
        } else {
          // For non-array fields, check if value is in operatorValue
          return Array.isArray(operatorValue) && operatorValue.includes(value);
        }
      case '$nin':
        if (Array.isArray(value)) {
          // For array fields, check if NO elements in the array match any value in operatorValue
          return Array.isArray(operatorValue) && !operatorValue.some(opVal => value.includes(opVal));
        } else {
          // For non-array fields, check if value is not in operatorValue
          return Array.isArray(operatorValue) && !operatorValue.includes(value);
        }
      case '$regex':
        const regex = new RegExp(operatorValue, options.caseInsensitive ? 'i' : '');
        // For array fields, test regex against each element
        if (Array.isArray(value)) {
          return value.some(element => regex.test(String(element)));
        }
        // For non-array fields, test regex against the value directly
        return regex.test(String(value));
      case '$contains':
        if (Array.isArray(value)) {
          return value.includes(operatorValue);
        }
        return String(value).includes(String(operatorValue));
      case '$all':
        if (!Array.isArray(value) || !Array.isArray(operatorValue)) {
          return false;
        }
        return operatorValue.every(item => value.includes(item));
      case '$exists':
        return operatorValue ? (value !== undefined && value !== null) : (value === undefined || value === null);
      case '$size':
        if (Array.isArray(value)) {
          return value.length === operatorValue;
        }
        return false;
      default:
        return false;
    }
  }


  /**
   * Whether a field stores its values as numeric term IDs (term mapping)
   * @param {string} field
   * @returns {boolean}
   */
  _isTermMappingField(field) {
    const termManager = this.database && this.database.termManager
    return !!(termManager &&
      Array.isArray(termManager.termMappingFields) &&
      termManager.termMappingFields.includes(field))
  }

  /**
   * Translate stored term IDs back to terms for matching
   * @param {Array} ids
   * @returns {Array}
   */
  _termIdsToTerms(ids) {
    const termManager = this.database.termManager
    return ids.map(id => {
      if (typeof id !== 'number') return id
      const term = termManager.getTerm(id)
      return term === null ? id : term
    })
  }

  /**
   * Translate numeric term IDs used in a query condition to their terms
   * @param {*} condition
   * @returns {*}
   */
  _normalizeTermCondition(condition) {
    const toTerm = value => {
      if (typeof value !== 'number') return value
      const term = this.database.termManager.getTerm(value)
      return term === null ? value : term
    }

    if (typeof condition === 'number') {
      return toTerm(condition)
    }

    if (condition instanceof RegExp || condition === null || typeof condition !== 'object') {
      return condition
    }

    if (Array.isArray(condition)) {
      return condition.map(toTerm)
    }

    const normalized = {}
    for (const [operator, operatorValue] of Object.entries(condition)) {
      const canonical = normalizeOperator(operator)
      if (canonical === '$in' || canonical === '$all' || canonical === '$nin') {
        const values = Array.isArray(operatorValue) ? operatorValue : [operatorValue]
        normalized[operator] = values.map(toTerm)
      } else if (canonical === '$eq') {
        normalized[operator] = toTerm(operatorValue)
      } else {
        normalized[operator] = operatorValue
      }
    }
    return normalized
  }

  /**
   * Preprocess query to handle array field syntax automatically
   * @param {Object} criteria - Query criteria
   * @returns {Object} - Processed criteria
   */
  preprocessQuery(criteria, nested = false) {
    if (!criteria || typeof criteria !== 'object' || Array.isArray(criteria)) {
      return criteria
    }

    const processed = {}
    
    for (const [field, value] of Object.entries(criteria)) {
      // $and / $or / $not hold nested criteria and must be processed recursively,
      // otherwise conditions inside logical operators never reach the $in form.
      if (field === '$and' || field === '$or') {
        processed[field] = Array.isArray(value)
          ? value.map(condition => this.preprocessQuery(condition, true))
          : value
        continue
      }

      if (field === '$not') {
        processed[field] = value && typeof value === 'object' && !Array.isArray(value)
          ? this.preprocessQuery(value, true)
          : value
        continue
      }

      // Check if this is a term mapping field
      const isTermMappingField = this.database.opts.termMapping && 
        this.database.termManager && 
        this.database.termManager.termMappingFields && 
        this.database.termManager.termMappingFields.includes(field)
      
      if (isTermMappingField) {
        // Handle term mapping field queries
        if (typeof value === 'string') {
          // Convert term to $in query for term mapping fields
          processed[field] = { $in: [value] }
        } else if (Array.isArray(value)) {
          // Convert array to $in query
          processed[field] = { $in: value }
        } else if (value && typeof value === 'object') {
          // Handle special query operators for term mapping
          if (value.$in) {
            processed[field] = { $in: value.$in }
          } else if (value.$all) {
            processed[field] = { $all: value.$all }
          } else {
            processed[field] = value
          }
        } else if (nested && (value === null || value === undefined)) {
          // Nested branches may test for a missing value (e.g. $not: {field: null});
          // only top-level null queries are rejected as invalid.
          processed[field] = value
        } else {
          // Invalid value for term mapping field
          throw new Error(`Invalid query for array field '${field}'. Use { $in: [value] } syntax or direct value.`)
        }
        
        if (this.database.opts.debugMode) {
          console.log(`🔍 Processed term mapping query for field '${field}':`, processed[field])
        }
      } else {
        // Check if this field is defined as an array in the schema
        const indexes = this.opts.indexes || {}
        const fieldConfig = indexes[field]
        const isArrayField = fieldConfig && 
          (Array.isArray(fieldConfig) && fieldConfig.includes('array') || 
           fieldConfig === 'array:string' ||
           fieldConfig === 'array:number' ||
           fieldConfig === 'array:boolean')
        
        if (isArrayField) {
          // Handle array field queries
          if (typeof value === 'string' || typeof value === 'number') {
            // Convert direct value to $in query for array fields
            processed[field] = { $in: [value] }
          } else if (Array.isArray(value)) {
            // Convert array to $in query
            processed[field] = { $in: value }
          } else if (value && typeof value === 'object') {
            // Already properly formatted query object
            processed[field] = value
          } else {
            // Invalid value for array field
            throw new Error(`Invalid query for array field '${field}'. Use { $in: [value] } syntax or direct value.`)
          }
        } else {
          // Non-array field, keep as is
          processed[field] = value
        }
      }
    }
    
    return processed
  }

  /**
   * Determine which query strategy to use
   * @param {Object} criteria - Query criteria
   * @param {Object} options - Query options
   * @returns {string} - 'streaming' or 'indexed'
   */
  shouldUseStreaming(criteria, options = {}) {
    const { limit } = options; // No default limit
    const totalRecords = this.database.length || 0;

    // Strategy 1: Always streaming for queries without criteria
    if (!criteria || Object.keys(criteria).length === 0) {
      if (this.opts.debugMode) {
        console.log('📊 QueryStrategy: STREAMING - No criteria provided');
      }
      return 'streaming';
    }

    // Strategy 2: Check if all fields are indexed and support the operators used
    // First, check if $not is present at root level - if so, we need to use streaming for proper $not handling
    if (criteria.$not && !this.opts.termMapping) {
      if (this.opts.debugMode) {
        console.log('📊 QueryStrategy: STREAMING - $not operator requires streaming mode');
      }
      return 'streaming';
    }
    
    // OPTIMIZATION: For term mapping, we can process $not using indices
    if (criteria.$not && this.opts.termMapping) {
      // Check if all $not fields are indexed
      const notFields = Object.keys(criteria.$not)
      const allNotFieldsIndexed = notFields.every(field => 
        this.indexManager.opts.indexes && this.indexManager.opts.indexes[field]
      )
      
      if (allNotFieldsIndexed) {
        if (this.opts.debugMode) {
          console.log('📊 QueryStrategy: INDEXED - $not with term mapping can use indexed strategy');
        }
        // Continue to check other conditions instead of forcing streaming
      } else {
        if (this.opts.debugMode) {
          console.log('📊 QueryStrategy: STREAMING - $not fields not all indexed');
        }
        return 'streaming';
      }
    }
    
    // Handle $and / $or queries - every branch must be indexable to use indices
    for (const logicalOperator of ['$and', '$or']) {
      const branches = criteria[logicalOperator];
      if (!Array.isArray(branches)) continue;

      if (!branches.every(branch => this._isCriteriaIndexable(branch))) {
        if (this.opts.debugMode) {
          console.log(`📊 QueryStrategy: STREAMING - Some ${logicalOperator} conditions not indexed or operators not supported`);
        }
        return 'streaming';
      }
    }

    if (!this._isCriteriaIndexable(criteria)) {
      if (this.opts.debugMode) {
        console.log('📊 QueryStrategy: STREAMING - Some fields not indexed or operators not supported');
      }
      return 'streaming';
    }

    // OPTIMIZATION 2: Hybrid strategy - use pre-filtered streaming when index is empty
    const indexData = this.indexManager.index.data || {};
    const hasIndexData = Object.keys(indexData).some(field => this.indexManager.hasUsableIndexData(field));
    if (!hasIndexData) {
      // Check if we can use pre-filtered streaming with term mapping
      if (this.opts.termMapping && this._canUsePreFilteredStreaming(criteria)) {
        if (this.opts.debugMode) {
          console.log('📊 QueryStrategy: HYBRID - Using pre-filtered streaming with term mapping');
        }
        return 'streaming'; // Will use pre-filtered streaming in findWithStreaming
      }
      
      if (this.opts.debugMode) {
        console.log('📊 QueryStrategy: STREAMING - Index is empty and no pre-filtering available');
      }
      return 'streaming';
    }

    // Strategy 3: Streaming if limit is very high (only if database has records)
    if (totalRecords > 0 && limit > totalRecords * this.opts.streamingThreshold) {
      if (this.opts.debugMode) {
        console.log(`📊 QueryStrategy: STREAMING - High limit (${limit} > ${Math.round(totalRecords * this.opts.streamingThreshold)})`);
      }
      return 'streaming';
    }

    // Strategy 4: Use indexed strategy when all fields are indexed and streamingThreshold is respected
    if (this.opts.debugMode) {
      console.log(`📊 QueryStrategy: INDEXED - All fields indexed, using indexed strategy`);
    }
    return 'indexed';
  }

  /**
   * Whether a criteria object can be fully resolved through indexes
   * @param {Object} criteria - Criteria or a single logical branch
   * @returns {boolean} - True if every condition is index-backed
   */
  _isCriteriaIndexable(criteria) {
    if (!criteria || typeof criteria !== 'object' || Array.isArray(criteria)) {
      return false;
    }

    const fields = Object.keys(criteria);
    if (fields.length === 0) {
      return false;
    }

    return fields.every(field => {
      const value = criteria[field];

      if (field === '$and' || field === '$or') {
        return Array.isArray(value) &&
          value.length > 0 &&
          value.every(branch => this._isCriteriaIndexable(branch));
      }

      if (field === '$not') {
        // $not is only index-supported when term mapping is enabled
        if (!this.opts.termMapping || !value || typeof value !== 'object' || Array.isArray(value)) {
          return false;
        }
        const notFields = Object.keys(value);
        return notFields.length > 0 && notFields.every(notField =>
          !!(this.indexManager.opts.indexes && this.indexManager.opts.indexes[notField])
        );
      }

      if (field.startsWith('$')) {
        return false;
      }

      return this._isFieldConditionIndexable(field, value);
    });
  }

  /**
   * Whether a single field condition is supported by that field's index
   * @param {string} field - Field name
   * @param {*} condition - Condition value
   * @returns {boolean} - True if the index can answer this condition
   */
  _isFieldConditionIndexable(field, condition) {
    if (!this.indexManager.opts.indexes || !this.indexManager.opts.indexes[field]) {
      return false;
    }

    const indexType = this.indexManager.opts.indexes[field];

    // INTENTIONAL (CHANGELOG [2.2.5]): raw RegExp on string/term indexes is resolved
    // via index keys (not streaming). Do not revert to "regex => streaming".
    if (condition instanceof RegExp) {
      return indexType !== 'number' && indexType !== 'array:number';
    }

    // Index lookups cannot express "is null/undefined" reliably
    if (condition === null || condition === undefined) {
      return false;
    }

    if (typeof condition !== 'object' || Array.isArray(condition)) {
      return true;
    }

    const operators = Object.keys(condition).map(op => normalizeOperator(op));
    const isNumericIndex = indexType === 'number' || indexType === 'auto' || indexType === 'array:number';
    const disallowedForNumeric = ['$all', '$in', '$not', '$regex', '$contains', '$exists', '$size'];
    const disallowedDefault = ['$all', '$in', '$gt', '$gte', '$lt', '$lte', '$ne', '$not', '$regex', '$contains', '$exists', '$size'];

    if (this._isTermMappingField(field)) {
      const termMappingDisallowed = ['$gt', '$gte', '$lt', '$lte', '$ne', '$regex', '$contains', '$exists', '$size'];
      return operators.every(op => !termMappingDisallowed.includes(op));
    }

    const disallowed = isNumericIndex ? disallowedForNumeric : disallowedDefault;
    return operators.every(op => !disallowed.includes(op));
  }

  /**
   * Estimate number of results for a query
   * @param {Object} criteria - Query criteria
   * @param {number} totalRecords - Total records in database
   * @returns {number} - Estimated results
   */
  estimateQueryResults(criteria, totalRecords) {
    // If database is empty, return 0
    if (totalRecords === 0) {
      if (this.opts.debugMode) {
        console.log(`📊 Estimation: Database empty → 0 results`);
      }
      return 0;
    }

    let minResults = Infinity;

    for (const [field, condition] of Object.entries(criteria)) {
      // Check if field is indexed
      if (!this.indexManager.opts.indexes || !this.indexManager.opts.indexes[field]) {
        // Non-indexed field - assume it could match any record
        if (this.opts.debugMode) {
          console.log(`📊 Estimation: ${field} = non-indexed → ~${totalRecords} results`);
        }
        return totalRecords;
      }

      const fieldIndex = this.indexManager.index.data[field];
      
      if (!fieldIndex) {
        // Non-indexed field - assume it could match any record
        if (this.opts.debugMode) {
          console.log(`📊 Estimation: ${field} = non-indexed → ~${totalRecords} results`);
        }
        return totalRecords;
      }

      let fieldEstimate = 0;

      if (typeof condition === 'object' && !Array.isArray(condition)) {
        // Handle different types of operators
        for (const [operator, value] of Object.entries(condition)) {
          if (operator === '$all') {
            // Special handling for $all operator
            fieldEstimate = this.estimateAllOperator(fieldIndex, value);
          } else if (['$gt', '$gte', '$lt', '$lte', '$in', '$regex'].includes(operator)) {
            // Numeric and other operators
            fieldEstimate = this.estimateOperatorResults(fieldIndex, operator, value, totalRecords);
          } else {
            // Unknown operator, assume it could match any record
            fieldEstimate = totalRecords;
          }
        }
      } else {
        // Simple equality
        const recordIds = fieldIndex[condition];
        fieldEstimate = recordIds ? recordIds.length : 0;
      }

      if (this.opts.debugMode) {
        console.log(`📊 Estimation: ${field} = ${fieldEstimate} results`);
      }

      minResults = Math.min(minResults, fieldEstimate);
    }

    return minResults === Infinity ? 0 : minResults;
  }

  /**
   * Estimate results for $all operator
   * @param {Object} fieldIndex - Field index
   * @param {Array} values - Values to match
   * @returns {number} - Estimated results
   */
  estimateAllOperator(fieldIndex, values) {
    if (!Array.isArray(values) || values.length === 0) {
      return 0;
    }

    let minCount = Infinity;
    for (const value of values) {
      const recordIds = fieldIndex[value];
      const count = recordIds ? recordIds.length : 0;
      minCount = Math.min(minCount, count);
    }

    return minCount === Infinity ? 0 : minCount;
  }

  /**
   * Estimate results for operators
   * @param {Object} fieldIndex - Field index
   * @param {string} operator - Operator
   * @param {*} value - Value
   * @param {number} totalRecords - Total records
   * @returns {number} - Estimated results
   */
  estimateOperatorResults(fieldIndex, operator, value, totalRecords) {
    // This is a simplified estimation - in practice, you might want more sophisticated logic
    switch (operator) {
      case '$in':
        if (Array.isArray(value)) {
          let total = 0;
          for (const v of value) {
            const recordIds = fieldIndex[v];
            if (recordIds) total += recordIds.length;
          }
          return total;
        }
        break;
      case '$gt':
      case '$gte':
      case '$lt':
      case '$lte':
        // For range queries, estimate based on data distribution
        // This is a simplified approach - real implementation would be more sophisticated
        return Math.floor(totalRecords * 0.1); // Assume 10% of records match
      case '$regex':
        // Regex is hard to estimate without scanning
        return Math.floor(totalRecords * 0.05); // Assume 5% of records match
    }
    return 0;
  }

  /**
   * Validate strict query mode
   * @param {Object} criteria - Query criteria
   * @param {Object} options - Query options
   */
  validateStrictQuery(criteria, options = {}) {
    // Allow bypassing strict mode validation with allowNonIndexed option
    if (options.allowNonIndexed === true) {
      return; // Skip validation for this query
    }

    if (!criteria || Object.keys(criteria).length === 0) {
      return; // Empty criteria are always allowed
    }

    // Handle logical operators at the top level
    if (criteria.$not) {
      this.validateStrictQuery(criteria.$not, options);
      return;
    }

    if (criteria.$or && Array.isArray(criteria.$or)) {
      for (const orCondition of criteria.$or) {
        this.validateStrictQuery(orCondition, options);
      }
      return;
    }

    if (criteria.$and && Array.isArray(criteria.$and)) {
      for (const andCondition of criteria.$and) {
        this.validateStrictQuery(andCondition, options);
      }
      return;
    }

    // Get available indexed fields
    const indexedFields = Object.keys(this.indexManager.opts.indexes || {});
    const availableFields = indexedFields.length > 0 ? indexedFields.join(', ') : 'none';

    // Check each field
    const nonIndexedFields = [];
    for (const [field, condition] of Object.entries(criteria)) {
      // Skip logical operators
      if (field.startsWith('$')) {
        continue;
      }

      // Check if field is indexed
      if (!this.indexManager.opts.indexes || !this.indexManager.opts.indexes[field]) {
        nonIndexedFields.push(field);
      }

      // Check if condition uses supported operators
      if (typeof condition === 'object' && !Array.isArray(condition)) {
        const operators = Object.keys(condition);
        for (const op of operators) {
          if (!['$in', '$nin', '$contains', '$all', '$exists', '>', '>=', '<', '<=', '!=', 'contains', 'regex'].includes(op)) {
            throw new Error(`Operator '${op}' is not supported in strict mode for field '${field}'.`);
          }
        }
      }
    }

    // Generate appropriate error message
    if (nonIndexedFields.length > 0) {
      if (nonIndexedFields.length === 1) {
        throw new Error(`Strict indexed mode: Field '${nonIndexedFields[0]}' is not indexed. Available indexed fields: ${availableFields}`);
      } else {
        throw new Error(`Strict indexed mode: Fields '${nonIndexedFields.join("', '")}' are not indexed. Available indexed fields: ${availableFields}`);
      }
    }
  }

  /**
   * Update average time for performance tracking
   * @param {string} type - Type of operation ('streaming' or 'indexed')
   * @param {number} time - Time taken
   */
  updateAverageTime(type, time) {
    if (!this.usageStats[`${type}AverageTime`]) {
      this.usageStats[`${type}AverageTime`] = 0;
    }
    
    const currentAverage = this.usageStats[`${type}AverageTime`];
    const count = this.usageStats[`${type}Queries`] || 1;
    
    // Calculate running average
    this.usageStats[`${type}AverageTime`] = (currentAverage * (count - 1) + time) / count;
  }

  /**
   * OPTIMIZATION 2: Check if we can use pre-filtered streaming with term mapping
   * @param {Object} criteria - Query criteria
   * @returns {boolean} - True if pre-filtered streaming can be used
   */
  _canUsePreFilteredStreaming(criteria) {
    if (!criteria || typeof criteria !== 'object') {
      return false;
    }

    // Check if we have term mapping fields in the query
    const termMappingFields = Object.keys(this.opts.indexes || {});
    const queryFields = Object.keys(criteria).filter(field => !field.startsWith('$'));
    
    // Check if any query field is a term mapping field
    const hasTermMappingFields = queryFields.some(field => termMappingFields.includes(field));
    
    if (!hasTermMappingFields) {
      return false;
    }

    // Check if the query is simple enough for pre-filtering
    // Simple equality queries on term mapping fields work well with pre-filtering
    for (const [field, condition] of Object.entries(criteria)) {
      if (field.startsWith('$')) continue;
      
      if (termMappingFields.includes(field)) {
        // For term mapping fields, simple equality or $in queries work well
        if (typeof condition === 'string' ||
            (typeof condition === 'object' && condition !== null && condition.$in && Array.isArray(condition.$in))) {
          return true;
        }
      }
    }

    return false;
  }

  // Simplified term mapping - handled in TermManager
}
