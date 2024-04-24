package cccs.fluxcapacitor.tag

import org.apache.log4j.Logger

import com.google.common.hash.BloomFilter

import cccs.fluxcapacitor.RuleConf
import cccs.fluxcapacitor.TagCache

class ParentTag(tagName: String, ruleConf: RuleConf, tagCache: TagCache)
    extends CachableTag(tagName, ruleConf, tagCache) {

  override protected def makeBloomPutKey() =
    makeBloomKey(ruleConf.child)

  override protected def makeBloomGetKey() =
    makeBloomKey(ruleConf.parent)

  override def evaluate() = {
    if (log.isTraceEnabled) log.trace("evaluating")
    pushThenCheckCache()
    currentValue()
  }

  protected def pushThenCheckCache() = {
    if (currentValue()) {
      // put "this" tag in the bloom
      if (log.isTraceEnabled())
        log.trace("the tag was raised in this row, store tag in bloom")
      storeInCache()
    }
    // check parent for output value
    this.value = isCached()
  }
}
